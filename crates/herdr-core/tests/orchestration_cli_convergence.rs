#![cfg(unix)]

mod common;
#[path = "common/cli_convergence.rs"]
mod cli_convergence;

use cli_convergence::*;
use common::orchestration::{
    prepend_path, session_stopped, session_stopped_without_coordinator, start, workspace_create,
};
use common::{Session, orchestration::scratch_repo_with_tspec};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Output;

fn repo_slot(repo: &Path) -> String {
    repo.file_name().expect("repository slot").to_string_lossy().into_owned()
}

fn worktree_entries(s: &Session) -> Vec<String> {
    std::fs::read_dir(s.root.join("worktrees"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

fn worktree_tree(s: &Session) -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            out.push(path.clone());
            if path.is_dir() {
                walk(&path, out);
            }
        }
    }
    let mut out = Vec::new();
    walk(&s.root.join("worktrees"), &mut out);
    out.sort();
    out
}

fn read_state_file(s: &Session, relative: &str) -> Option<Vec<u8>> {
    std::fs::read(s.root.join("state/herdr-core/test").join(relative)).ok()
}

struct DispatchStateSnapshot {
    workspaces: Value,
    terminals: Value,
    worktrees: Vec<PathBuf>,
    workspaces_file: Option<Vec<u8>>,
    core_state_file: Option<Vec<u8>>,
    terminals_file: Option<Vec<u8>>,
}

fn dispatch_state_snapshot(s: &Session) -> DispatchStateSnapshot {
    DispatchStateSnapshot {
        workspaces: torcho_ok(s, &["--json", "worktree", "list"]),
        terminals: s.json(&["ls", "--all"]),
        worktrees: worktree_tree(s),
        workspaces_file: read_state_file(s, "orchestration/workspaces.json"),
        core_state_file: read_state_file(s, "orchestration/core-state.json"),
        terminals_file: read_state_file(s, "terminals.json"),
    }
}

fn assert_dispatch_refusal_has_no_side_effects(
    s: &Session,
    before: DispatchStateSnapshot,
    request_id: &str,
    out: &Output,
) {
    assert_eq!(out.status.code(), Some(12), "stdout={} stderr={}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "bare_repository", "{error}");
    let after = dispatch_state_snapshot(s);
    assert_eq!(after.workspaces, before.workspaces, "workspace records must not change");
    assert_eq!(after.terminals, before.terminals, "terminal records must not change");
    assert_eq!(after.worktrees, before.worktrees, "worktree files must not change");
    assert_eq!(after.workspaces_file, before.workspaces_file, "workspaces.json must not change");
    assert!(after.workspaces_file.is_none(), "legacy workspaces.json must not be created");
    assert_eq!(after.core_state_file, before.core_state_file, "core-state.json must not change");
    assert_eq!(after.terminals_file, before.terminals_file, "terminals.json must not change");
    assert_eq!(torcho(s, &["--json", "get", "--batch", request_id]).status.code(), Some(3), "no batch record");
}

#[test]
fn first_dispatch_registers_repository_and_reuses_its_slot() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let worktree_root = s.root.join("worktrees").canonicalize().unwrap();
    let state_before = core_state(&s);
    let items = json!([{
        "task": {"source": "direct", "task_key": "first-dispatch"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let first = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--input", &items]);
    assert_eq!(
        first.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    let result: Value = serde_json::from_slice(&first.stdout).expect("first dispatch json");
    assert_eq!(result["outcome"], "committed", "{result}");
    let workspace_id = result["items"][0]["worktree_uuid"].as_str().expect("worktree uuid");
    let workspace = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(workspace["repos"].as_array().map(Vec::len), Some(1), "one repository registered: {workspace}");
    let repos = workspace["repos"].as_array().expect("repos");
    assert!(
        repos[0]["common_dir"].as_str().is_some_and(|path| Path::new(path).ends_with(".git")),
        "registration records the resolved common dir: {repos:?}"
    );
    let created = workspace["worktrees"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["name"] == format!("new-{}", &workspace_id[..12])))
        .or_else(|| workspace["worktrees"].as_array().and_then(|list| list.first()))
        .unwrap_or_else(|| panic!("auto-created workspace is recorded: {workspace}"));
    let created_path = Path::new(created["path"].as_str().expect("workspace path"));
    assert_eq!(
        created_path.parent().and_then(Path::parent),
        Some(worktree_root.as_path()),
        "workspace path uses one repository slot: {}",
        created_path.display()
    );
    assert_eq!(
        created_path.strip_prefix(&worktree_root).unwrap().iter().next().map(|seg| seg.to_string_lossy().into_owned()),
        Some(repo_slot(&repo))
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", "--force", &terminal]);
    }
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--input", &items]);
    assert_eq!(replay.status.code(), Some(0), "{}", String::from_utf8_lossy(&replay.stderr));
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("first dispatch replay");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    assert_eq!(
        replay_json["items"][0]["worktree_uuid"].as_str(),
        Some(workspace_id),
        "replay reuses the first workspace: {replay_json}"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(Vec::len),
        Some(1),
        "replay creates no second workspace"
    );
    s.json(&["server", "stop"]);
    start(&s);
    let restored = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--input", &items]);
    assert_eq!(restored.status.code(), Some(0), "{}", String::from_utf8_lossy(&restored.stderr));
    let restored_json: Value = serde_json::from_slice(&restored.stdout).expect("first dispatch restart replay");
    assert_eq!(restored_json["outcome"], "replayed", "{restored_json}");
    assert_eq!(
        restored_json["items"][0]["worktree_uuid"].as_str(),
        Some(workspace_id),
        "restart replay reuses the persisted registration and workspace: {restored_json}"
    );
    let after_restart = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(
        after_restart["repos"].as_array().map(Vec::len),
        Some(1),
        "restart replay keeps one registration: {after_restart}"
    );
    assert_eq!(
        after_restart["worktrees"].as_array().map(Vec::len),
        Some(1),
        "restart replay creates no second workspace: {after_restart}"
    );
    assert_ne!(core_state(&s), state_before, "the first dispatch changed state");
}

#[test]
fn first_dispatch_refuses_invalid_checkout_without_registration_or_workspace() {
    let s = session_stopped();
    start(&s);
    let not_repo = s.root.join("not-a-repository");
    std::fs::create_dir_all(&not_repo).unwrap();
    let state_before = core_state(&s);
    let out = torcho(
        &s,
        &[
            "--json",
            "dispatch",
            &not_repo.display().to_string(),
            "req-invalid",
            "--input",
            r#"[{"prompt":"inspect","overrides":{"program":"sleep 30"}}]"#,
        ],
    );
    assert_eq!(out.status.code(), Some(12), "invalid checkout is a pre-commit refusal");
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["status"], "refused", "{error}");
    assert_eq!(error["error"]["kind"], "git_failed", "{error}");
    assert!(error["error"]["message"].as_str().is_some_and(|text| text.contains("not-a-repository")), "{error}");
    assert_eq!(core_state(&s), state_before, "invalid checkout leaves state unchanged");
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"])["repos"], json!([]));
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-invalid"]).status.code(), Some(3));
}

#[test]
fn first_dispatch_missing_program_registers_nothing() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let items = json!([{
        "task": {"source": "direct", "task_key": "missing-program"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing-program", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let workspace = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(workspace["repos"], json!([]), "missing program must not register the checkout");
    assert_eq!(workspace["worktrees"], json!([]), "missing program must not create a workspace");
    assert_eq!(worktree_entries(&s), Vec::<String>::new(), "missing program must not create worktree directories");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-missing-program"]).status.code(), Some(3));
}

#[test]
fn registered_repository_new_item_without_program_creates_no_worktree() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    workspace_create(&s, &repo_s, "first", "first-branch", "HEAD");
    let before = torcho_ok(&s, &["--json", "worktree", "list"]);
    let items = json!([{
        "task": {"source": "direct", "task_key": "missing-program-after-registration"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing-program-registered", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"]), before, "refusal must not rewrite existing records");
    assert_eq!(
        worktree_entries(&s).into_iter().filter(|entry| entry == &repo_slot(&repo)).count(),
        1,
        "refusal must not add worktree directories"
    );
}

#[test]
fn first_dispatch_failure_keeps_auto_registration_for_retry() {
    let mut s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    let fake_bin = s.root.join("fake-bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    let fake_sh = fake_bin.join("sh");
    std::fs::write(
        &fake_sh,
        "#!/bin/sh\nif [ -e \"$HOME/probe-fail\" ]; then\n  case \"$2\" in\n    *memory_pressure*) echo 'probe failure' >&2; exit 1;;\n  esac\nfi\nexec /bin/sh \"$@\"\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_sh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    prepend_path(&mut s, &fake_bin);
    start(&s);
    let repo_s = repo.display().to_string();
    let worktree_root = s.root.join("worktrees").canonicalize().unwrap();
    let failing = json!([
        {
            "task": {"source": "direct", "task_key": "failed-first"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"program": "sh -c 'sleep 30'"}
        }
    ]);
    std::fs::write(s.root.join("probe-fail"), "").unwrap();
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-first-failed", "--input", &failing.to_string()]);
    assert_eq!(failed.status.code(), Some(12), "{}", String::from_utf8_lossy(&failed.stderr));
    let error: Value = serde_json::from_slice(&failed.stderr).expect("failure json");
    assert_eq!(error["error"]["kind"], "batch_refused", "{}", String::from_utf8_lossy(&failed.stderr));
    let after_failure = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(
        after_failure["worktrees"].as_array().map(Vec::len),
        Some(0),
        "failed first dispatch rolls back its worktrees: {after_failure}"
    );
    let repos = after_failure["repos"].as_array().expect("repos");
    assert_eq!(repos.len(), 1, "failed first dispatch keeps one registration: {after_failure}");
    assert!(
        repos[0]["common_dir"].as_str().is_some_and(|path| Path::new(path).ends_with(".git")),
        "registration records the resolved common dir: {repos:?}"
    );
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-first-failed"]).status.code(), Some(3));
    std::fs::remove_file(s.root.join("probe-fail")).unwrap();
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["repos"].as_array().map(Vec::len),
        Some(1),
        "the retained registration is persisted exactly once across restart"
    );

    let retry = json!([{
        "task": {"source": "direct", "task_key": "first-retry"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-first-retry", "--input", &retry.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("retry dispatch json");
    let retried = result["items"][0]["worktree_uuid"].as_str().expect("retried worktree");
    let after_retry = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(after_retry["repos"].as_array().map(Vec::len), Some(1), "retry reuses the registration: {after_retry}");
    let retried_path = after_retry["worktrees"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["name"] == format!("new-{}", &retried[..12])))
        .or_else(|| after_retry["worktrees"].as_array().and_then(|list| list.first()))
        .and_then(|ws| ws["path"].as_str())
        .expect("retried workspace path");
    let relative = Path::new(retried_path).strip_prefix(&worktree_root).unwrap();
    assert_eq!(relative.components().count(), 2, "retry path has one repository segment: {retried_path}");
    assert_eq!(
        relative.iter().next().map(|seg| seg.to_string_lossy().into_owned()),
        Some(repo_slot(&repo)),
        "retry uses the original repository slot: {retried_path}"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", "--force", &terminal]);
    }
}

#[test]
fn first_dispatch_permission_refusal_registers_nothing() {
    let s = session_stopped_without_coordinator();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let items = json!([{
        "task": {"source": "direct", "task_key": "planner-target"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"role": "planner", "program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-refused", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "role_denied", "{error}");
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["repos"],
        json!([]),
        "permission refusal must not register the checkout"
    );
    assert_eq!(worktree_entries(&s), Vec::<String>::new());
}

#[test]
fn first_dispatch_existing_registration_is_unchanged_by_explicit_target_refusal() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let registered = workspace_create(&s, &repo_s, "first", "first-branch", "HEAD");
    let before = torcho_ok(&s, &["--json", "worktree", "list"]);
    let items = json!([{
        "task": {"source": "direct", "task_key": "explicit-missing"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": "does-not-exist", "program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-explicit", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"]), before, "refusal must not rewrite registrations");
    assert_eq!(before["worktrees"][0]["name"], registered["name"]);
    assert_eq!(before["worktrees"][0]["handle"], registered["handle"]);
}

#[test]
fn first_dispatch_cross_repository_refusal_registers_nothing() {
    let s = session_stopped();
    let repo_a = scratch_repo_with_tspec(&s.root);
    let repo_b = s.root.join("repo-b");
    std::fs::create_dir_all(&repo_b).unwrap();
    let git = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .args(args)
            .current_dir(&repo_b)
            .status()
            .expect("git runs");
        assert!(status.success(), "git {args:?}");
    };
    git(&["init", "-q", "-b", "main", "."]);
    git(&["config", "user.email", "t@t.t"]);
    git(&["config", "user.name", "t"]);
    std::fs::write(repo_b.join("f.txt"), "hi\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "init"]);
    start(&s);
    let repo_a_s = repo_a.display().to_string();
    let created = workspace_create(&s, &repo_a_s, "first", "first-branch", "HEAD");
    let workspace_a = created["workspace_id"].as_str().expect("workspace").to_string();
    let repo_b_s = repo_b.display().to_string();
    let items = json!([
        {
            "task": {"source": "direct", "task_key": "explicit-a"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"worktree_uuid": &workspace_a, "program": "sh -c 'sleep 30'"}
        },
        {
            "task": {"source": "direct", "task_key": "new-b"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"program": "sh -c 'sleep 30'"}
        }
    ]);
    let out = torcho(&s, &["--json", "dispatch", &repo_b_s, "req-cross", "--input", &items.to_string()]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let repos = torcho_ok(&s, &["--json", "worktree", "list"])["repos"].as_array().map(Vec::len).unwrap_or(0);
    assert_eq!(repos, 1, "cross-repository refusal must not register the new checkout");
    let workspaces = torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"]
        .as_array()
        .map(Vec::len)
        .unwrap_or(0);
    assert_eq!(workspaces, 1, "cross-repository refusal must not create a workspace");
    assert!(
        !s.root.join("worktrees").join(repo_slot(&repo_b)).exists(),
        "cross-repository refusal must not create the new repository slot"
    );
}

#[test]
fn first_dispatch_post_registration_refusal_keeps_one_registration_across_restart() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let items = json!([{
        "prompt": "runtime work",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-domain", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let after_failure = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(after_failure["worktrees"], json!([]), "write-domain refusal must roll back its worktrees");
    assert_eq!(
        after_failure["repos"].as_array().map(Vec::len),
        Some(1),
        "the authorized registration is kept: {after_failure}"
    );
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["repos"].as_array().map(Vec::len),
        Some(1),
        "the registration survives restart exactly once"
    );
}

#[test]
fn first_dispatch_startup_gate_refusal_registers_nothing() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();
    std::fs::write(orch_dir.join(herdr_core::orchestration::audit::FILE), b"{\"event\":\"barrier_cleared\"").unwrap();
    start(&s);
    let repo_s = repo.display().to_string();
    let items = json!([{
        "task": {"source": "direct", "task_key": "gated-first"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-gated", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "startup_reconcile_pending", "{error}");
    let workspace = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(workspace["repos"], json!([]));
    assert_eq!(workspace["worktrees"], json!([]));
    assert_eq!(worktree_entries(&s), Vec::<String>::new());
}

#[test]
fn first_dispatch_refuses_bare_checkout_without_registration() {
    let s = session_stopped();
    let bare = s.root.join("bare.git");
    let status = std::process::Command::new("git")
        .args(["init", "--bare", "-q", "-b", "main"])
        .arg(&bare)
        .status()
        .expect("git runs");
    assert!(status.success(), "bare repository init");
    start(&s);
    let bare_s = bare.display().to_string();
    let items = json!([{
        "task": {"source": "direct", "task_key": "bare-first"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &bare_s, "req-bare", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "bare_repository", "{error}");
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"])["repos"], json!([]));
    assert_eq!(worktree_entries(&s), Vec::<String>::new());
}

#[test]
fn linked_worktree_explicit_target_on_bare_checkout_is_refused_without_side_effects() {
    let s = session_stopped();
    let source = scratch_repo_with_tspec(&s.root);
    let bare = s.root.join("bare.git");
    let linked = s.root.join("linked");
    assert!(
        std::process::Command::new("git")
            .args(["clone", "--bare", "-q"])
            .arg(&source)
            .arg(&bare)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&bare)
            .args(["worktree", "add", "-q", "-b", "linked"])
            .arg(&linked)
            .status()
            .unwrap()
            .success()
    );
    start(&s);
    let registered = workspace_create(&s, linked.to_str().unwrap(), "existing", "existing", "HEAD");
    let before = dispatch_state_snapshot(&s);
    let items = json!([{
        "task": {"source": "direct", "task_key": "linked-existing"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": registered["workspace_id"], "program": "sleep 30"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-linked", "--input", &items]);
    assert_dispatch_refusal_has_no_side_effects(&s, before, "req-bare-linked", &out);
}

#[test]
fn linked_worktree_new_item_on_bare_checkout_is_refused_without_side_effects() {
    let s = session_stopped();
    let source = scratch_repo_with_tspec(&s.root);
    let bare = s.root.join("bare.git");
    let linked = s.root.join("linked");
    assert!(
        std::process::Command::new("git")
            .args(["clone", "--bare", "-q"])
            .arg(&source)
            .arg(&bare)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&bare)
            .args(["worktree", "add", "-q", "-b", "linked"])
            .arg(&linked)
            .status()
            .unwrap()
            .success()
    );
    start(&s);
    let registered = workspace_create(&s, linked.to_str().unwrap(), "existing", "existing", "HEAD");
    let before = dispatch_state_snapshot(&s);
    let items = json!([
        {
            "task": {"source": "direct", "task_key": "linked-mixed"},
            "claim": {"scope": "proven", "files": ["a.txt"], "resources": []},
            "overrides": {"worktree_uuid": registered["workspace_id"], "program": "sleep 30"}
        },
        {
            "task": {"source": "direct", "task_key": "linked-new"},
            "claim": {"scope": "proven", "files": ["b.txt"], "resources": []},
            "overrides": {"program": "sleep 30"}
        }
    ])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-mixed", "--input", &items]);
    assert_dispatch_refusal_has_no_side_effects(&s, before, "req-bare-mixed", &out);
}

#[test]
fn linked_worktree_fork_item_on_bare_checkout_is_refused_without_side_effects() {
    let s = session_stopped();
    let source = scratch_repo_with_tspec(&s.root);
    let bare = s.root.join("bare.git");
    let linked = s.root.join("linked");
    assert!(
        std::process::Command::new("git")
            .args(["clone", "--bare", "-q"])
            .arg(&source)
            .arg(&bare)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        std::process::Command::new("git")
            .arg("-C")
            .arg(&bare)
            .args(["worktree", "add", "-q", "-b", "linked"])
            .arg(&linked)
            .status()
            .unwrap()
            .success()
    );
    start(&s);
    let registered = workspace_create(&s, linked.to_str().unwrap(), "existing", "existing", "HEAD");
    let items = json!([
        {
            "task": {"source": "direct", "task_key": "linked-source"},
            "claim": {"scope": "proven", "files": ["a.txt"], "resources": []},
            "overrides": {"worktree_uuid": registered["workspace_id"], "program": "sleep 30"}
        },
        {
            "task": {"source": "direct", "task_key": "linked-fork"},
            "claim": {"scope": "proven", "files": ["b.txt"], "resources": []},
            "fork": "source-agent-0000000000000000000",
            "overrides": {"program": "sleep 30"}
        }
    ])
    .to_string();
    seed_fork_source(&s, registered["workspace_id"].as_str().unwrap(), "claude");
    let before = dispatch_state_snapshot(&s);
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-fork", "--input", &items]);
    assert_dispatch_refusal_has_no_side_effects(&s, before, "req-bare-fork", &out);
}

#[test]
fn first_dispatch_refusal_leaves_no_state_after_restart() {
    let s = session_stopped_without_coordinator();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let items = json!([{
        "task": {"source": "direct", "task_key": "planner-target-restart"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"role": "planner", "program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-refused-restart", "--input", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"])["repos"], json!([]));
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"], json!([]));
}

#[test]
fn kill_paths_enforce_ownership_force_guard_and_terminal_semantics() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    let items = json!([
        {
            "task": {"source": "direct", "task_key": "kill-cancel-target"},
            "claim": {"scope": "proven", "files": ["a.txt"], "resources": []},
            "overrides": {"program": "sh -c 'sleep 30'"}
        },
        {
            "task": {"source": "direct", "task_key": "kill-force-target"},
            "claim": {"scope": "proven", "files": ["b.txt"], "resources": []},
            "overrides": {"program": "sh -c 'sleep 30'"}
        }
    ])
    .to_string();
    let dispatched = torcho_ok(&s, &["--json", "dispatch", &repo_s, "req-kill-e2e", "--input", &items]);
    let run_cancel = dispatched["items"][0]["run_uuid"].as_str().expect("cancel run").to_string();
    let term_cancel = dispatched["items"][0]["terminal"].as_str().expect("cancel terminal").to_string();
    let run_force = dispatched["items"][1]["run_uuid"].as_str().expect("force run").to_string();
    let term_force = dispatched["items"][1]["terminal"].as_str().expect("force terminal").to_string();

    common::wait_until("both bound terminals are live", || {
        common::get(&s, &term_cancel)["state"] == "live" && common::get(&s, &term_force)["state"] == "live"
    });

    // Kill refused while a run is active.
    let unforced = s.program(common::binary::test_bin()).args(["kill", &term_cancel]).output().unwrap();
    assert!(!unforced.status.success(), "hc kill without --force must be refused");
    assert!(
        String::from_utf8_lossy(&unforced.stderr).contains("run_bound"),
        "stderr={}",
        String::from_utf8_lossy(&unforced.stderr)
    );
    assert_eq!(common::get(&s, &term_cancel)["state"], "live");

    // Force does not expand authority for a caller inside an active Run terminal.
    let mut conn = s.connect();
    let forced_by_run = conn.call(
        1,
        "terminal.kill",
        json!({"terminal": term_cancel, "force": true, "caller": term_force}),
    );
    assert_eq!(forced_by_run["error"]["data"]["kind"], "denied", "{forced_by_run}");
    assert_eq!(common::get(&s, &term_cancel)["state"], "live");

    // Unauthorized caller cannot cancel the Run or signal its terminal.
    let unauth = s
        .program(common::orchestration::torcho_bin())
        .env("TORCHO_COORDINATOR_TOKEN", "ff".repeat(32))
        .args(["--json", "run", "cancel", &run_cancel])
        .output()
        .unwrap();
    assert!(!unauth.status.success(), "unauthorized torcho run cancel must fail");
    assert!(
        String::from_utf8_lossy(&unauth.stderr).contains("role_denied"),
        "stderr={}",
        String::from_utf8_lossy(&unauth.stderr)
    );
    assert_eq!(common::get(&s, &term_cancel)["state"], "live");

    // Authorized coordinator cancels the Run cleanly; repeat cancel is idempotent.
    let cancelled = torcho_ok(&s, &["--json", "run", "cancel", &run_cancel]);
    assert_eq!(cancelled["state"], "cancelled", "{cancelled}");
    assert_ne!(common::get(&s, &term_cancel)["state"], "live");
    let repeated = torcho_ok(&s, &["--json", "run", "cancel", &run_cancel]);
    assert_eq!(repeated["state"], "cancelled", "{repeated}");

    // Forced kill by local operator stops the bound terminal and parks its Run.
    let forced_out = s.json(&["kill", "--force", &term_force]);
    assert_ne!(forced_out["state"], "live", "{forced_out}");
    common::wait_until("forced-kill run parks in waiting", || {
        let view = torcho_ok(&s, &["--json", "get", &run_force]);
        view["state"] == "waiting"
    });

    // Plain unbound terminals retain released hc kill and hc rm behaviour.
    let plain = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 30"])["address"]
        .as_str()
        .expect("plain terminal address")
        .to_string();
    let killed_plain = s.json(&["kill", &plain]);
    assert_ne!(killed_plain["state"], "live", "{killed_plain}");
    let removed_plain = s.json(&["rm", &plain]);
    assert_eq!(removed_plain["removed"], plain, "{removed_plain}");
}

#[test]
fn partial_batch_exposes_bound_facts_and_replays_committed_truth() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    // Create a live holder at t1, then rewind next_id so the next batch's first item
    // fails at external_start on the occupied reservation while its sibling binds cleanly.
    let holder_items = json!([{
        "task": {"source": "direct", "task_key": "btb-holder"},
        "claim": {"scope": "proven", "files": ["holder.txt"], "resources": []},
        "overrides": {"program": "sh -c 'sleep 60'"}
    }])
    .to_string();
    let holder = torcho(&s, &["--json", "dispatch", &repo_s, "req-btb-holder", "--input", &holder_items]);
    assert_eq!(
        holder.status.code(),
        Some(0),
        "holder dispatch: stdout={} stderr={}",
        String::from_utf8_lossy(&holder.stdout),
        String::from_utf8_lossy(&holder.stderr)
    );
    let holder_json: Value = serde_json::from_slice(&holder.stdout).expect("holder dispatch json");
    let holder_terminal = holder_json["items"][0]["terminal"].as_str().expect("holder terminal").to_string();

    assert!(s.hc(&["server", "stop"]).status.success());
    let terminals_path = s.root.join("state/herdr-core/test/terminals.json");
    let mut registry: Value = serde_json::from_slice(&std::fs::read(&terminals_path).expect("terminals.json")).expect("registry json");
    registry["next_id"] = json!(1);
    std::fs::write(&terminals_path, serde_json::to_vec_pretty(&registry).expect("registry bytes")).expect("write terminals.json");
    start(&s);
    common::wait_until_for(
        "held terminal recovers after restart",
        std::time::Duration::from_secs(20),
        || common::get(&s, &holder_terminal)["state"] == "live",
    );

    let items = json!([
        {
            "task": {"source": "direct", "task_key": "btb-first"},
            "claim": {"scope": "proven", "files": ["first.txt"], "resources": []},
            "overrides": {"program": "sh -c 'sleep 60'"}
        },
        {
            "task": {"source": "direct", "task_key": "btb-second"},
            "claim": {"scope": "proven", "files": ["second.txt"], "resources": []},
            "overrides": {"program": "sh -c 'sleep 60'"}
        }
    ])
    .to_string();
    let first = torcho(&s, &["--json", "dispatch", &repo_s, "req-btb-partial", "--input", &items]);
    assert_eq!(
        first.status.code(),
        Some(13),
        "partial batch exits 13: stdout={} stderr={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    let dispatched: Value = serde_json::from_slice(&first.stdout).expect("partial dispatch json");
    assert_eq!(dispatched["outcome"], "committed", "{dispatched}");
    assert_eq!(dispatched["status"], "partial", "{dispatched}");

    let dispatched_items = dispatched["items"].as_array().expect("items");
    let good = dispatched_items
        .iter()
        .find(|item| item["state"] == "started")
        .unwrap_or_else(|| panic!("started sibling missing: {dispatched}"));
    let bad = dispatched_items
        .iter()
        .find(|item| item["state"] == "failed")
        .unwrap_or_else(|| panic!("failed sibling missing: {dispatched}"));
    let run_uuid = good["run_uuid"].as_str().expect("run_uuid");
    let node_uuid = good["node_uuid"].as_str().expect("node_uuid");
    let agent_uuid = good["agent_uuid"].as_str().expect("agent_uuid");
    let terminal = good["terminal"].as_str().expect("terminal");
    assert_ne!(run_uuid, node_uuid);
    assert_ne!(run_uuid, agent_uuid);
    assert_ne!(node_uuid, agent_uuid);
    assert!(good["worktree_uuid"].as_str().is_some_and(|id| !id.is_empty()), "{good}");
    assert_eq!(common::get(&s, terminal)["state"], "live");

    assert_eq!(bad["stage"], "external_start", "{bad}");
    assert!(
        bad["reason"].as_str().is_some_and(|r| r.contains("reserved terminal")),
        "failed item exposes explicit reason: {bad}"
    );

    // Per-item read view matches the committed batch response.
    let batch_view = torcho_ok(&s, &["--json", "get", "--batch", "req-btb-partial"]);
    assert_eq!(batch_view["status"], "partial", "{batch_view}");
    assert_eq!(batch_view["items"], dispatched["items"], "{batch_view}");

    // Persisted core-state.json snapshot matches committed facts.
    let state_bytes = read_state_file(&s, "orchestration/core-state.json").expect("core-state.json");
    let state_json: Value = serde_json::from_slice(&state_bytes).expect("core-state json");
    let persisted_run = state_json["runs"]
        .as_object()
        .and_then(|runs| runs.values().find(|r| r["run_uuid"] == run_uuid))
        .unwrap_or_else(|| panic!("persisted run {run_uuid} missing in core-state.json: {}", state_json["runs"]));
    assert_eq!(persisted_run["node_uuid"], node_uuid);
    assert_eq!(persisted_run["agent_uuid"], agent_uuid);
    assert_eq!(persisted_run["terminal"], terminal);

    let terminals_before = s.json(&["ls", "--all"]);
    let workspaces_before = torcho_ok(&s, &["--json", "worktree", "list"]);

    // Same-key replay before and after restart returns committed truth without new side effects.
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-btb-partial", "--input", &items]);
    assert_eq!(replay.status.code(), Some(13), "{}", String::from_utf8_lossy(&replay.stderr));
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("replay json");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    assert_eq!(replay_json["items"], dispatched["items"]);

    assert!(s.hc(&["server", "stop"]).status.success());
    start(&s);
    let after_restart = torcho(&s, &["--json", "dispatch", &repo_s, "req-btb-partial", "--input", &items]);
    assert_eq!(after_restart.status.code(), Some(13), "{}", String::from_utf8_lossy(&after_restart.stderr));
    let after_json: Value = serde_json::from_slice(&after_restart.stdout).expect("restart replay json");
    assert_eq!(after_json["outcome"], "replayed", "{after_json}");
    assert_eq!(after_json["items"], dispatched["items"]);
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"]), workspaces_before);
    assert_eq!(
        s.json(&["ls", "--all"])["terminals"].as_array().map(Vec::len),
        terminals_before["terminals"].as_array().map(Vec::len)
    );

    let _ = s.json(&["kill", "--force", terminal]);
    let _ = s.json(&["kill", "--force", &holder_terminal]);
}

#[test]
fn terminal_labels_enforce_uniqueness_spaces_deletion_and_unified_views() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    let t1 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t1 address")
        .to_string();
    let t2 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t2 address")
        .to_string();

    let mut conn = s.connect();
    let mut seq = 1u64;
    let mut rpc = |method: &str, params: Value| {
        let id = seq;
        seq += 1;
        conn.call(id, method, params)
    };
    let assigned = rpc(
        "terminal.label_assign",
        json!({
            "terminal": t1,
            "space": "ws-1",
            "label": "planner-1",
            "source": "workspace",
            "owner": "owner-a"
        }),
    );
    assert_eq!(assigned["result"]["terminal_id"], t1, "{assigned}");
    assert_eq!(assigned["result"]["label"], "planner-1", "{assigned}");
    assert_eq!(assigned["result"]["space"], "ws-1", "{assigned}");
    assert_eq!(assigned["result"]["source"], "workspace", "{assigned}");
    assert_eq!(assigned["result"]["owner"], "owner-a", "{assigned}");
    let expected_t1 = assigned["result"].clone();

    // Scenario: Duplicate label is rejected with existing identity and no suffixing.
    let dup = rpc(
        "terminal.label_assign",
        json!({
            "terminal": t2,
            "space": "ws-1",
            "label": "planner-1",
            "source": "dispatch",
            "owner": "owner-b"
        }),
    );
    assert_eq!(dup["error"]["data"]["kind"], "label_taken", "{dup}");
    assert!(dup["error"]["message"].as_str().is_some_and(|m| m.contains(&t1)), "{dup}");
    assert!(s.json(&["get", &t2]).get("terminal_label").is_none(), "duplicate left t2 unlabeled");

    // Wrong owner cannot overwrite an owned label.
    let wrong_owner = rpc(
        "terminal.label_assign",
        json!({
            "terminal": t1,
            "space": "ws-1",
            "label": "other-label",
            "source": "caller",
            "owner": "owner-b"
        }),
    );
    assert_eq!(wrong_owner["error"]["data"]["kind"], "forbidden", "{wrong_owner}");

    // Label is never accepted as a terminal identity.
    let by_label = rpc(
        "terminal.label_assign",
        json!({
            "terminal": "planner-1",
            "space": "ws-1",
            "label": "renamed",
            "source": "caller"
        }),
    );
    assert_eq!(by_label["error"]["data"]["kind"], "invalid_params", "{by_label}");

    // Same label in another space is valid and preserves its own space and owner.
    let other_space = rpc(
        "terminal.label_assign",
        json!({
            "terminal": t2,
            "space": "ws-2",
            "label": "planner-1",
            "source": "dispatch",
            "owner": "owner-b"
        }),
    );
    assert_eq!(other_space["result"]["terminal_id"], t2, "{other_space}");
    assert_eq!(other_space["result"]["space"], "ws-2", "{other_space}");
    assert_eq!(other_space["result"]["owner"], "owner-b", "{other_space}");

    // Unified views agree on identity, label, space, source, and owner.
    let resolved_t1 = rpc("terminal.label_resolve", json!({ "space": "ws-1", "label": "planner-1" }));
    let resolved_t2 = rpc("terminal.label_resolve", json!({ "space": "ws-2", "label": "planner-1" }));
    assert_eq!(resolved_t1["result"], expected_t1, "{resolved_t1}");
    assert_eq!(resolved_t2["result"], other_space["result"], "{resolved_t2}");
    assert_eq!(s.json(&["get", &t1])["terminal_label"], expected_t1);
    let read_t1 = rpc("terminal.read", json!({ "terminal": t1, "lines": 5 }));
    assert_eq!(read_t1["result"]["terminal_label"], expected_t1, "{read_t1}");

    // Scenario: Identity is authoritative — deleting t1 releases its label and returns not_found.
    let _ = s.json(&["kill", "--force", &t1]);
    let _ = s.json(&["rm", &t1]);
    let stale = rpc("terminal.label_resolve", json!({ "space": "ws-1", "label": "planner-1" }));
    assert_eq!(stale["error"]["data"]["kind"], "not_found", "{stale}");
    assert!(s.json(&["ls", "--all"])["terminals"].as_array().unwrap().iter().all(|t| t["address"] != t1));

    let t3 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t3 address")
        .to_string();
    let rebound = rpc(
        "terminal.label_assign",
        json!({
            "terminal": t3,
            "space": "ws-1",
            "label": "planner-1",
            "source": "dispatch",
            "owner": "owner-c"
        }),
    );
    assert_eq!(rebound["result"]["terminal_id"], t3, "{rebound}");
    assert_eq!(
        rpc("terminal.label_resolve", json!({ "space": "ws-1", "label": "planner-1" }))["result"],
        rebound["result"]
    );

    // Scenario: Workspace and dispatch agree on the single bound terminal label.
    let items = json!([{
        "task": {"source": "direct", "task_key": "tlc-dispatch"},
        "claim": {"scope": "proven", "files": ["label.txt"], "resources": []},
        "overrides": {"program": "sh -c 'sleep 60'"}
    }])
    .to_string();
    let dispatched = torcho(&s, &["--json", "dispatch", &repo_s, "req-tlc-label", "--input", &items]);
    assert_eq!(
        dispatched.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&dispatched.stdout),
        String::from_utf8_lossy(&dispatched.stderr)
    );
    let dispatch_json: Value = serde_json::from_slice(&dispatched.stdout).expect("dispatch json");
    let item = &dispatch_json["items"][0];
    let dt = item["terminal"].as_str().expect("dispatched terminal");
    let agent_uuid = item["agent_uuid"].as_str().expect("agent_uuid");
    let _worktree_uuid = item["worktree_uuid"].as_str().expect("worktree_uuid");
    let run_uuid = item["run_uuid"].as_str().expect("run_uuid");
    let d_label = &item["terminal_label"];
    assert_eq!(d_label["terminal_id"], dt, "{item}");
    assert_eq!(d_label["space"], "torcho.children", "{item}");
    assert_eq!(d_label["source"], "dispatch", "{item}");
    assert_eq!(d_label["owner"], agent_uuid, "{item}");

    let batch_view = torcho_ok(&s, &["--json", "get", "--batch", "req-tlc-label"]);
    assert_eq!(batch_view["items"][0]["terminal_label"], *d_label, "{batch_view}");
    let run_view = torcho_ok(&s, &["--json", "get", run_uuid, "--full"]);
    assert_eq!(run_view["full"]["terminal_label"], *d_label, "{run_view}");
    assert_eq!(s.json(&["get", dt])["terminal_label"], *d_label);
    let d_read = rpc("terminal.read", json!({ "terminal": dt, "lines": 5 }));
    assert_eq!(d_read["result"]["terminal_label"], *d_label, "{d_read}");

    let _ = s.json(&["kill", "--force", dt]);
    let _ = s.json(&["kill", "--force", &t2]);
    let _ = s.json(&["kill", "--force", &t3]);
}

#[test]
fn auto_return_wait_timeout_late_result_and_restart_do_not_duplicate() {
    use herdr_core::orchestration::auto_return::{
        DeliveryEvent, DeliveryState, TurnDelivery, WaitCloseReason, can_retry_delivery, close_wait_batch,
        transition_delivery, wrap_turn_result,
    };

    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    let items = json!([{
        "task": {"source": "direct", "task_key": "sar-live"},
        "claim": {"scope": "proven", "files": ["sar.txt"], "resources": []},
        "overrides": {"program": "sh -c 'sleep 60'"}
    }])
    .to_string();
    let dispatched = torcho(&s, &["--json", "dispatch", &repo_s, "req-sar-e2e", "--input", &items]);
    assert_eq!(
        dispatched.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&dispatched.stdout),
        String::from_utf8_lossy(&dispatched.stderr)
    );
    let dispatch_json: Value = serde_json::from_slice(&dispatched.stdout).expect("dispatch json");
    let item = &dispatch_json["items"][0];
    let terminal = item["terminal"].as_str().expect("terminal").to_string();
    let run_uuid = item["run_uuid"].as_str().expect("run_uuid").to_string();
    let terminals_before = s.json(&["ls", "--all"])["terminals"].as_array().map(Vec::len);
    let workspaces_before = torcho_ok(&s, &["--json", "worktree", "list"]);

    let base_turn = |key: &str, addr: Option<&str>, idempotent: bool| TurnDelivery {
        turn_key: key.into(),
        parent_id: "parent".into(),
        child_handle: format!("child-{key}"),
        run_handle: Some(run_uuid.clone()),
        verified_terminal: addr.map(str::to_string),
        verified_machine: None,
        delivery_key: format!("dk-{key}"),
        state: DeliveryState::Pending,
        batch_id: None,
        result_text: Some("done".into()),
        binding_unknown: addr.is_none(),
        recipient_idempotent_verified: idempotent,
    };

    let mut turns = vec![
        transition_delivery(
            &base_turn("ready", Some(&terminal), true),
            DeliveryEvent::WaitLocked { batch_id: "b-sar".into(), ready: true },
        )
        .unwrap(),
        transition_delivery(
            &base_turn("slow", None, false),
            DeliveryEvent::WaitLocked { batch_id: "b-sar".into(), ready: false },
        )
        .unwrap(),
    ];
    assert_eq!(
        close_wait_batch(&mut turns, "b-sar", WaitCloseReason::AllReady).unwrap_err().kind,
        "invalid_transition"
    );
    let partition = close_wait_batch(&mut turns, "b-sar", WaitCloseReason::Deadline).unwrap();
    assert_eq!(partition.completed.len(), 1);
    assert_eq!(partition.pending.len(), 1);
    assert!(wrap_turn_result(&partition.completed[0], "ok <forged>").unwrap().contains(&format!("id=\"{terminal}\"")));
    assert_eq!(wrap_turn_result(&partition.pending[0], "late"), None, "missing address emits no placeholder");

    let state_file = s.root.join("auto-return-snapshot.json");
    std::fs::write(&state_file, serde_json::to_vec(&turns).unwrap()).unwrap();

    assert!(s.hc(&["server", "stop"]).status.success());
    start(&s);
    assert_eq!(s.json(&["ls", "--all"])["terminals"].as_array().map(Vec::len), terminals_before);
    assert_eq!(torcho_ok(&s, &["--json", "worktree", "list"]), workspaces_before);

    let mut reloaded: Vec<TurnDelivery> = serde_json::from_slice(&std::fs::read(&state_file).unwrap()).unwrap();
    assert_eq!(reloaded[0].delivery_key, "dk-ready");
    assert_eq!(reloaded[0].state, DeliveryState::BatchCommitted);
    assert!(can_retry_delivery(&reloaded[0]));
    let late = transition_delivery(&reloaded[1], DeliveryEvent::ResultReady).unwrap();
    assert_eq!(late.state, DeliveryState::IndividualCommitted);
    assert!(!can_retry_delivery(&late), "unverified recipient blocks blind retry");
    assert_eq!(
        transition_delivery(&reloaded[0], DeliveryEvent::RecipientAck { delivery_key: "wrong".into() })
            .unwrap_err()
            .kind,
        "invalid_transition"
    );
    reloaded[0] = transition_delivery(
        &reloaded[0],
        DeliveryEvent::RecipientAck { delivery_key: "dk-ready".into() },
    )
    .unwrap();
    assert_eq!(reloaded[0].state, DeliveryState::Acknowledged);

    let _ = s.json(&["kill", "--force", &terminal]);
}

#[test]
fn launch_observation_rejects_old_generation_wrong_label_and_preserves_timeout_and_eintr() {
    use herdr_core::terminals::{LaunchObservation, LaunchOutcome, LaunchRecord, LaunchTarget, Observed};
    use std::collections::BTreeMap;

    let s = session_stopped();
    start(&s);

    // Launch a real retained isolated terminal so we verify its live generation cannot
    // satisfy a new request targeting a different holder/generation or label.
    let old_term = s.json(&["run", "--bg", "--label", "space=ws-1", "--label", "label=old", "--", "sh", "-c", "sleep 60"]);
    let old_addr = old_term["address"].as_str().expect("old address").to_string();
    let old_pid = common::get(&s, &old_addr)["pid"].as_u64().map(|p| p as u32);
    assert!(old_pid.is_some(), "retained terminal exposes observed pid");

    let status = s.json(&["server", "status"]);
    let core_id = status["core"]["id"].as_str().expect("core id").to_string();
    let core_name = status["core"]["name"].as_str().expect("core name").to_string();
    let holder_instance = status["holder"]["instance"].as_str().expect("holder instance").to_string();

    let expected_labels = BTreeMap::from([("space".to_string(), "ws-1".to_string()), ("label".to_string(), "new".to_string())]);
    let target = LaunchTarget {
        request_id: "req-tlt-e2e".into(),
        address: old_addr.clone(),
        labels: expected_labels.clone(),
        parent: None,
        holder: "new-holder-gen".into(),
    };
    let mut record = LaunchRecord::new(target.clone());
    record.machine = Some(core_name);
    record.core_instance = Some(core_id);

    // Scenario: A previous process / wrong label cannot prove a new launch.
    let old_obs = LaunchObservation {
        observation_id: "obs-old-gen".into(),
        address: old_addr.clone(),
        labels: BTreeMap::from([("space".to_string(), "ws-1".to_string()), ("label".to_string(), "old".to_string())]),
        parent: None,
        snapshot: true,
        holder: holder_instance.clone(),
        pid: old_pid,
    };
    assert_eq!(record.label_mismatch(&old_obs), vec![("label".into(), "new".into(), Some("old".into()))]);
    assert_eq!(record.observe(old_obs), Observed::Unproven);
    assert_eq!(record.outcome, None);
    assert_eq!(record.observations.len(), 1);

    // Scenario: Timeout does not invent an address; late launch appends to separate history once.
    assert!(record.settle_with_evidence(
        LaunchOutcome::Timeout,
        Some("placement deadline expired".into()),
        Some("timer".into()),
        Some(1500),
    ));
    let late_obs = LaunchObservation {
        observation_id: "obs-late-match".into(),
        address: old_addr.clone(),
        labels: expected_labels.clone(),
        parent: None,
        snapshot: true,
        holder: "new-holder-gen".into(),
        pid: old_pid,
    };
    assert_eq!(record.observe(late_obs.clone()), Observed::Late);
    assert_eq!(record.observe(late_obs), Observed::Duplicate);
    assert_eq!(record.outcome, Some(LaunchOutcome::Timeout));
    assert_eq!(record.observations.len(), 1);
    assert_eq!(record.late_observations.len(), 1);

    // Scenario: Round-trip persisted record and verify EINTR boundary stays unknown/timeout.
    let saved = serde_json::to_vec(&record).unwrap();
    let reloaded: LaunchRecord = serde_json::from_slice(&saved).unwrap();
    assert_eq!(reloaded, record);

    let mut eintr_unknown = LaunchRecord::new(target.clone());
    assert!(eintr_unknown.settle_storage_interrupt("snapshot_write", false, 320));
    assert_eq!(eintr_unknown.outcome, Some(LaunchOutcome::Unknown));
    assert_eq!(eintr_unknown.error_source.as_deref(), Some("external_storage_eintr"));

    let mut eintr_timeout = LaunchRecord::new(target);
    assert!(eintr_timeout.settle_storage_interrupt("snapshot_read", true, 5000));
    assert_eq!(eintr_timeout.outcome, Some(LaunchOutcome::Timeout));
    assert_eq!(eintr_timeout.error_source.as_deref(), Some("external_storage_eintr"));

    // Confirm real matching observation against a second terminal proves placement.
    let new_term = s.json(&["run", "--bg", "--label", "space=ws-1", "--label", "label=placed", "--", "sh", "-c", "sleep 60"]);
    let new_addr = new_term["address"].as_str().expect("new address").to_string();
    let new_pid = common::get(&s, &new_addr)["pid"].as_u64().map(|p| p as u32);
    let placed_labels = BTreeMap::from([("space".to_string(), "ws-1".to_string()), ("label".to_string(), "placed".to_string())]);
    let mut live_record = LaunchRecord::new(LaunchTarget {
        request_id: "req-tlt-placed".into(),
        address: new_addr.clone(),
        labels: placed_labels.clone(),
        parent: None,
        holder: holder_instance.clone(),
    });
    assert_eq!(
        live_record.observe(LaunchObservation {
            observation_id: "obs-placed".into(),
            address: new_addr.clone(),
            labels: placed_labels,
            parent: None,
            snapshot: true,
            holder: holder_instance,
            pid: new_pid,
        }),
        Observed::Placement
    );
    assert_eq!(live_record.outcome, Some(LaunchOutcome::Launched));

    let _ = s.json(&["kill", "--force", &old_addr]);
    let _ = s.json(&["kill", "--force", &new_addr]);
}

#[test]
fn recovery_wait_broken_attempt_and_exit_without_acceptance() {
    use herdr_core::orchestration::core_store::{CORE_STATE_FILE, CoreStore, KIND_RECOVERY_REQUIRED};
    use herdr_core::orchestration::run::verdict::{acceptance_passed, verification_blocker};
    use herdr_core::runtime::TerminalObservation;
    use herdr_core::terminals::{NewTerminal, Registry};

    let mut s = session_stopped();
    let fake_bin = s.root.join("fake-bin");
    std::fs::create_dir_all(&fake_bin).unwrap();
    let fake_sh = fake_bin.join("sh");
    std::fs::write(
        &fake_sh,
        "#!/bin/sh\ncase \"$2\" in\n  *cpu_free*)\n    printf 'load1 0.1\\nload5 0.1\\ncpus 10\\navailable 34359738368\\ncpu_free 100\\n'\n    exit 0\n    ;;\nesac\nexec /bin/sh \"$@\"\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_sh, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    prepend_path(&mut s, &fake_bin);
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    let items = json!([{
        "task": {"source": "direct", "task_key": "rra-recovery"},
        "claim": {"scope": "proven", "files": ["rra.txt"], "resources": []},
        "overrides": {"program": "sh -c 'sleep 60'"}
    }])
    .to_string();
    let dispatched = torcho(&s, &["--json", "dispatch", &repo_s, "req-rra-recovery", "--input", &items]);
    assert_eq!(
        dispatched.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&dispatched.stdout),
        String::from_utf8_lossy(&dispatched.stderr)
    );
    let dispatch_json: Value = serde_json::from_slice(&dispatched.stdout).expect("dispatch json");
    let run_uuid = dispatch_json["items"][0]["run_uuid"].as_str().expect("run_uuid").to_string();
    let terminal = dispatch_json["items"][0]["terminal"].as_str().expect("terminal").to_string();
    let raw_state = read_state_file(&s, "orchestration/core-state.json").expect("core-state.json");
    let state_json: Value = serde_json::from_slice(&raw_state).expect("parse core-state.json");
    let node_uuid = state_json["runs"][&run_uuid]["node_uuid"].as_str().expect("node_uuid").to_string();

    // Durable wait survives daemon restart with the same typed cause and owner.
    let mut conn = s.connect();
    let paused = conn.call(
        1,
        "node.pause",
        json!({
            "node_uuid": node_uuid,
            "wait_owner": "human:owner-1",
            "reason": "hold for operator check",
            "coordinator_token": common::orchestration::COORDINATOR,
        }),
    );
    assert_eq!(paused["result"]["node_state"], "waiting", "{paused}");
    assert_eq!(paused["result"]["wait"]["wait_cause"], "paused_by_human", "{paused}");
    assert_eq!(paused["result"]["wait"]["wait_owner"], "human:owner-1", "{paused}");
    drop(conn);

    assert!(s.hc(&["server", "stop"]).status.success());
    let paused_bytes = read_state_file(&s, "orchestration/core-state.json").expect("persisted paused state");
    start(&s);

    let after_view = torcho_ok(&s, &["--json", "get", &run_uuid]);
    assert_eq!(after_view["state"], "waiting", "{after_view}");
    let mut conn = s.connect();
    let repaused = conn.call(
        2,
        "node.pause",
        json!({
            "node_uuid": node_uuid,
            "wait_owner": "human:owner-1",
            "reason": "idempotent check",
            "coordinator_token": common::orchestration::COORDINATOR,
        }),
    );
    assert_eq!(repaused["result"]["node_state"], "waiting", "{repaused}");
    assert_eq!(repaused["result"]["wait"]["wait_cause"], "paused_by_human", "{repaused}");
    assert_eq!(repaused["result"]["wait"]["wait_owner"], "human:owner-1", "{repaused}");
    drop(conn);
    let _ = s.json(&["kill", "--force", &terminal]);
    assert!(s.hc(&["server", "stop"]).status.success());

    // Broken attempt references fail closed without rewriting core-state.json.
    let base: Value = serde_json::from_slice(&paused_bytes).expect("parse paused core-state.json");

    let mut missing = base.clone();
    let next_attempt = missing["nodes"][&node_uuid]["attempt"].as_u64().expect("node attempt") + 1;
    missing["nodes"][&node_uuid]["attempt"] = json!(next_attempt);
    let missing_dir = s.root.join("broken-missing-attempt");
    std::fs::create_dir_all(&missing_dir).expect("missing_dir");
    let missing_bytes = serde_json::to_vec_pretty(&missing).expect("encode missing attempt");
    std::fs::write(missing_dir.join(CORE_STATE_FILE), &missing_bytes).expect("write missing attempt");
    let missing_err = CoreStore::load(&missing_dir).expect_err("missing bound run must fail closed");
    assert_eq!(missing_err.kind, KIND_RECOVERY_REQUIRED, "{missing_err:?}");
    assert!(missing_err.message.contains("has no bound run"), "{missing_err:?}");
    assert_eq!(std::fs::read(missing_dir.join(CORE_STATE_FILE)).expect("read back"), missing_bytes);

    let mut dup = base;
    let mut dup_run = dup["runs"][&run_uuid].clone();
    dup_run["run_uuid"] = json!("dup-run-id");
    dup_run["terminal"] = Value::Null;
    dup["runs"]["dup-run-id"] = dup_run;
    let dup_dir = s.root.join("broken-duplicate-attempt");
    std::fs::create_dir_all(&dup_dir).expect("dup_dir");
    let dup_bytes = serde_json::to_vec_pretty(&dup).expect("encode dup attempt");
    std::fs::write(dup_dir.join(CORE_STATE_FILE), &dup_bytes).expect("write dup attempt");
    let dup_err = CoreStore::load(&dup_dir).expect_err("duplicate bound run must fail closed");
    assert_eq!(dup_err.kind, KIND_RECOVERY_REQUIRED, "{dup_err:?}");
    assert!(dup_err.message.contains("has multiple bound runs"), "{dup_err:?}");
    assert_eq!(std::fs::read(dup_dir.join(CORE_STATE_FILE)).expect("read back"), dup_bytes);

    // Zero-code executor exit without acceptance evidence cannot pass the verification gate.
    let mut reg = Registry::default();
    let term_id = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("terminal creates");
    reg.finish(term_id, Some(0), None, "exited", 2000);
    let observed = TerminalObservation::from_terminal(&reg.terminals[&term_id]);
    assert!(observed.exit_proven);
    assert_eq!(observed.exit_code, Some(0));
    assert!(!acceptance_passed(&[]));
    let blocker = verification_blocker(&observed, &[]).expect("exit 0 without acceptance must block");
    assert!(blocker.starts_with("evidence_not_recorded:"), "blocker={blocker}");
}

