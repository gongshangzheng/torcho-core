#![cfg(unix)]

mod common;

use common::orchestration::{
    prepend_path, session_stopped, session_stopped_without_coordinator, start, torcho_bin,
};
use common::{Session, orchestration::scratch_repo_with_tspec};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Output, Stdio};
use std::time::{Duration, Instant};

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_ok(s: &Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|error| {
        panic!(
            "torcho {args:?} bad JSON: {error}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

fn core_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or(Value::Null)
}

fn setup(workspaces: usize) -> (Session, PathBuf, Vec<String>) {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let mut ids = Vec::new();
    for index in 0..workspaces {
        let name = format!("w{}", index + 1);
        let ws = torcho_ok(&s, &["--json", "workspace", "create", &repo_s, &name, &format!("branch/{name}"), "HEAD"]);
        ids.push(ws["workspace_id"].as_str().expect("workspace id").to_string());
    }
    (s, repo, ids)
}

fn repo_slot(repo: &Path) -> String {
    repo.file_name().expect("repository slot").to_string_lossy().into_owned()
}

fn wait_until(what: &str, seconds: u64, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(120));
    }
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
        workspaces: torcho_ok(s, &["--json", "workspace", "ls"]),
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
    let first = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--items", &items]);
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
    let workspace = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(workspace["repos"].as_array().map(Vec::len), Some(1), "one repository registered: {workspace}");
    let repos = workspace["repos"].as_array().expect("repos");
    assert!(
        repos[0]["common_dir"].as_str().is_some_and(|path| Path::new(path).ends_with(".git")),
        "registration records the resolved common dir: {repos:?}"
    );
    let created = workspace["workspaces"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["workspace_id"] == workspace_id))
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
        s.json(&["kill", &terminal]);
    }
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--items", &items]);
    assert_eq!(replay.status.code(), Some(0), "{}", String::from_utf8_lossy(&replay.stderr));
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("first dispatch replay");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    assert_eq!(
        replay_json["items"][0]["worktree_uuid"].as_str(),
        Some(workspace_id),
        "replay reuses the first workspace: {replay_json}"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(Vec::len),
        Some(1),
        "replay creates no second workspace"
    );
    s.json(&["server", "stop"]);
    start(&s);
    let restored = torcho(&s, &["--json", "dispatch", &repo_s, "req-first", "--items", &items]);
    assert_eq!(restored.status.code(), Some(0), "{}", String::from_utf8_lossy(&restored.stderr));
    let restored_json: Value = serde_json::from_slice(&restored.stdout).expect("first dispatch restart replay");
    assert_eq!(restored_json["outcome"], "replayed", "{restored_json}");
    assert_eq!(
        restored_json["items"][0]["worktree_uuid"].as_str(),
        Some(workspace_id),
        "restart replay reuses the persisted registration and workspace: {restored_json}"
    );
    let after_restart = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(
        after_restart["repos"].as_array().map(Vec::len),
        Some(1),
        "restart replay keeps one registration: {after_restart}"
    );
    assert_eq!(
        after_restart["workspaces"].as_array().map(Vec::len),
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
            "--items",
            r#"[{"prompt":"inspect","overrides":{"program":"sleep 30"}}]"#,
        ],
    );
    assert_eq!(out.status.code(), Some(12), "invalid checkout is a pre-commit refusal");
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["status"], "refused", "{error}");
    assert_eq!(error["error"]["kind"], "git_failed", "{error}");
    assert!(error["error"]["message"].as_str().is_some_and(|text| text.contains("not-a-repository")), "{error}");
    assert_eq!(core_state(&s), state_before, "invalid checkout leaves state unchanged");
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"])["repos"], json!([]));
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
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing-program", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let workspace = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(workspace["repos"], json!([]), "missing program must not register the checkout");
    assert_eq!(workspace["workspaces"], json!([]), "missing program must not create a workspace");
    assert_eq!(worktree_entries(&s), Vec::<String>::new(), "missing program must not create worktree directories");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-missing-program"]).status.code(), Some(3));
}

#[test]
fn registered_repository_new_item_without_program_creates_no_worktree() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    torcho_ok(&s, &["--json", "workspace", "create", &repo_s, "first", "first-branch", "HEAD"]);
    let before = torcho_ok(&s, &["--json", "workspace", "ls"]);
    let items = json!([{
        "task": {"source": "direct", "task_key": "missing-program-after-registration"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing-program-registered", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"]), before, "refusal must not rewrite existing records");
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
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-first-failed", "--items", &failing.to_string()]);
    assert_eq!(failed.status.code(), Some(12), "{}", String::from_utf8_lossy(&failed.stderr));
    let error: Value = serde_json::from_slice(&failed.stderr).expect("failure json");
    assert_eq!(error["error"]["kind"], "batch_refused", "{}", String::from_utf8_lossy(&failed.stderr));
    let after_failure = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(
        after_failure["workspaces"].as_array().map(Vec::len),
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
        torcho_ok(&s, &["--json", "workspace", "ls"])["repos"].as_array().map(Vec::len),
        Some(1),
        "the retained registration is persisted exactly once across restart"
    );

    let retry = json!([{
        "task": {"source": "direct", "task_key": "first-retry"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-first-retry", "--items", &retry.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("retry dispatch json");
    let retried = result["items"][0]["worktree_uuid"].as_str().expect("retried worktree");
    let after_retry = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(after_retry["repos"].as_array().map(Vec::len), Some(1), "retry reuses the registration: {after_retry}");
    let retried_path = after_retry["workspaces"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["workspace_id"] == retried))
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
        s.json(&["kill", &terminal]);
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
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-refused", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "role_denied", "{error}");
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["repos"],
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
    let registered = torcho_ok(&s, &["--json", "workspace", "create", &repo_s, "first", "first-branch", "HEAD"]);
    let before = torcho_ok(&s, &["--json", "workspace", "ls"]);
    let items = json!([{
        "task": {"source": "direct", "task_key": "explicit-missing"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": "does-not-exist", "program": "sh -c 'sleep 30'"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-explicit", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"]), before, "refusal must not rewrite registrations");
    assert_eq!(before["workspaces"][0]["workspace_id"], registered["workspace_id"]);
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
    let created = torcho_ok(&s, &["--json", "workspace", "create", &repo_a_s, "first", "first-branch", "HEAD"]);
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
    let out = torcho(&s, &["--json", "dispatch", &repo_b_s, "req-cross", "--items", &items.to_string()]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let repos = torcho_ok(&s, &["--json", "workspace", "ls"])["repos"].as_array().map(Vec::len).unwrap_or(0);
    assert_eq!(repos, 1, "cross-repository refusal must not register the new checkout");
    let workspaces = torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"]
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
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-domain", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let after_failure = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(after_failure["workspaces"], json!([]), "write-domain refusal must roll back its worktrees");
    assert_eq!(
        after_failure["repos"].as_array().map(Vec::len),
        Some(1),
        "the authorized registration is kept: {after_failure}"
    );
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["repos"].as_array().map(Vec::len),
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
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-gated", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "startup_reconcile_pending", "{error}");
    let workspace = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(workspace["repos"], json!([]));
    assert_eq!(workspace["workspaces"], json!([]));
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
    let out = torcho(&s, &["--json", "dispatch", &bare_s, "req-bare", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    let error: Value = serde_json::from_slice(&out.stderr).expect("refusal json");
    assert_eq!(error["error"]["kind"], "bare_repository", "{error}");
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"])["repos"], json!([]));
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
    let registered =
        torcho_ok(&s, &["--json", "workspace", "create", linked.to_str().unwrap(), "existing", "existing", "HEAD"]);
    let before = dispatch_state_snapshot(&s);
    let items = json!([{
        "task": {"source": "direct", "task_key": "linked-existing"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": registered["workspace_id"], "program": "sleep 30"}
    }])
    .to_string();
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-linked", "--items", &items]);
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
    let registered =
        torcho_ok(&s, &["--json", "workspace", "create", linked.to_str().unwrap(), "existing", "existing", "HEAD"]);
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
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-mixed", "--items", &items]);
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
    let registered =
        torcho_ok(&s, &["--json", "workspace", "create", linked.to_str().unwrap(), "existing", "existing", "HEAD"]);
    let items = json!([
        {
            "task": {"source": "direct", "task_key": "linked-source"},
            "claim": {"scope": "proven", "files": ["a.txt"], "resources": []},
            "overrides": {"worktree_uuid": registered["workspace_id"], "program": "sleep 30"}
        },
        {
            "task": {"source": "direct", "task_key": "linked-fork"},
            "claim": {"scope": "proven", "files": ["b.txt"], "resources": []},
            "fork": "executor-source",
            "overrides": {"program": "sleep 30"}
        }
    ])
    .to_string();
    seed_fork_source(&s, registered["workspace_id"].as_str().unwrap(), "claude");
    let before = dispatch_state_snapshot(&s);
    let out = torcho(&s, &["--json", "dispatch", bare.to_str().unwrap(), "req-bare-fork", "--items", &items]);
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
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-refused-restart", "--items", &items]);
    assert_eq!(out.status.code(), Some(12), "{}", String::from_utf8_lossy(&out.stderr));
    s.json(&["server", "stop"]);
    start(&s);
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"])["repos"], json!([]));
    assert_eq!(torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"], json!([]));
}

#[test]
fn dispatch_cmd_results_and_failures_are_durable_in_get_and_get_batch() {
    let (s, repo, workspaces) = setup(2);
    let ws = workspaces[0].clone();
    let ws_other = workspaces[1].clone();
    let repo_s = repo.display().to_string();
    let secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let items = json!([{
        "cmd": format!("printf 'cmd-summary-ok {} '; head -c 2000 /dev/zero | tr '\\0' 'x'; exit 0", secret),
        "overrides": {"worktree_uuid": ws, "accept": "true", "title": "cmd ok"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-ok", "--items", &items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("dispatch json: stderr={}", String::from_utf8_lossy(&out.stderr)));
    let node_uuid = result["items"][0]["node_uuid"].as_str().expect("node uuid").to_string();
    let run_uuid = result["items"][0]["run_uuid"].as_str().expect("run uuid").to_string();
    let agent_uuid = result["items"][0]["agent_uuid"].as_str().expect("cmd agent identity");
    assert_ne!(agent_uuid, run_uuid, "cmd agent is distinct from its run: {result}");
    wait_until("cmd success settles", 20, || {
        let out = torcho(&s, &["--json", "get", &run_uuid]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .is_some_and(|value| value["state"] == "completed" && value["outcome"] == "succeeded")
    });
    let detail = torcho_ok(&s, &["--json", "get", &run_uuid]);
    assert_eq!(detail["node_uuid"], node_uuid.as_str(), "{detail}");
    assert_eq!(detail["agent_uuid"], agent_uuid, "{detail}");
    assert_eq!(detail["ended"], true, "{detail}");
    assert_eq!(detail["outcome"], "succeeded", "{detail}");
    assert_eq!(detail["exit_code"], 0, "{detail}");
    assert!(detail["duration_ms"].is_number(), "{detail}");
    assert!(detail["output_summary"].as_str().is_some_and(|text| text.contains("cmd-summary-ok")), "{detail}");
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-ok"]);
    let item = &batch["items"][0];
    assert_eq!(item["ended"], true, "{batch}");
    assert_eq!(item["outcome"], "succeeded", "{batch}");
    assert_eq!(item["exit_code"], 0, "{batch}");
    assert!(item["duration_ms"].is_number(), "{batch}");
    let summary = item["output_summary"].as_str().unwrap_or_default();
    assert!(summary.contains("cmd-summary-ok"), "{batch}");
    assert!(summary.len() <= 1024, "output summary is bounded: {}", summary.len());
    assert!(!summary.contains(secret), "output summary redacts long secrets: {summary}");
    assert!(summary.contains("[redacted]"), "output summary marks redacted tokens: {summary}");

    let resource_conflict = json!([
        {
            "prompt": "a",
            "claim": {"scope": "whole_repository", "files": [], "resources": ["res-shared"]},
            "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
        },
        {
            "prompt": "b",
            "claim": {"scope": "whole_repository", "files": [], "resources": ["res-shared"]},
            "overrides": {"worktree_uuid": ws_other, "program": "sh -c 'sleep 30'"}
        }
    ]);
    let conflict = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-resource-conflict", "--items", &resource_conflict.to_string()],
    );
    assert_eq!(
        conflict.status.code(),
        Some(12),
        "intra-batch resource conflict refuses: {}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    assert!(
        String::from_utf8_lossy(&conflict.stderr).contains("res-shared"),
        "{}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-resource-conflict"]).status.code(), Some(3));

    let bad = json!([{
        "cmd": "echo bad-output; exit 3",
        "overrides": {"worktree_uuid": ws, "accept": "true"}
    }]);
    assert_eq!(
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-bad", "--items", &bad.to_string()]).status.code(),
        Some(0)
    );
    let bad_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-bad"]);
    let bad_node = bad_batch["items"][0]["node_uuid"].as_str().expect("bad node").to_string();
    let bad_run = bad_batch["items"][0]["run_uuid"].as_str().expect("bad run").to_string();
    wait_until("cmd failure settles", 20, || {
        let out = torcho(&s, &["--json", "get", &bad_run]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "failed")
    });
    let bad_detail = torcho_ok(&s, &["--json", "get", &bad_run]);
    assert_eq!(bad_detail["ended"], true, "{bad_detail}");
    assert_eq!(bad_detail["outcome"], "failed", "{bad_detail}");
    assert_eq!(bad_detail["exit_code"], 3, "{bad_detail}");
    assert_eq!(bad_detail["failure_reason"], "nonzero_exit", "{bad_detail}");
    assert!(bad_detail["output_summary"].as_str().is_some_and(|text| text.contains("bad-output")), "{bad_detail}");
    let state = core_state(&s);
    assert!(
        state["nodes"][&bad_node]["deterministic_receipt"].is_null(),
        "nonzero exit must not fabricate a deterministic receipt: {}",
        state["nodes"][&bad_node]
    );

    let timeout_items = json!([{
        "cmd": "printf slow; sleep 5",
        "overrides": {"worktree_uuid": ws, "accept": "true", "timeout_ms": 300}
    }]);
    assert_eq!(
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-timeout", "--items", &timeout_items.to_string()])
            .status
            .code(),
        Some(0)
    );
    let timeout_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-timeout"]);
    let timeout_node = timeout_batch["items"][0]["node_uuid"].as_str().expect("timeout node").to_string();
    let timeout_run = timeout_batch["items"][0]["run_uuid"].as_str().expect("timeout run").to_string();
    wait_until("cmd timeout settles", 20, || {
        let out = torcho(&s, &["--json", "get", &timeout_run]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .is_some_and(|value| value["state"] == "failed" && value["failure_reason"] == "timeout")
    });
    let timeout_detail = torcho_ok(&s, &["--json", "get", &timeout_run]);
    assert_eq!(timeout_detail["node_uuid"], timeout_node.as_str(), "{timeout_detail}");
    assert_eq!(timeout_detail["outcome"], "failed", "{timeout_detail}");
    assert_eq!(timeout_detail["ended"], true, "{timeout_detail}");

    let shared_cmds = json!([
        {"cmd": "true", "overrides": {"worktree_uuid": ws, "accept": "true"}},
        {"cmd": "true", "overrides": {"worktree_uuid": ws, "accept": "true"}}
    ]);
    let shared = torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-shared", "--items", &shared_cmds.to_string()]);
    assert_eq!(shared.status.code(), Some(12), "two cmd items on one worktree are refused before commit");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-cmd-shared"]).status.code(), Some(3));

    let cancel_items = json!([{
        "cmd": "sleep 30",
        "overrides": {"worktree_uuid": ws, "accept": "true"}
    }]);
    let cancel_out =
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-cancel", "--items", &cancel_items.to_string()]);
    assert_eq!(
        cancel_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&cancel_out.stdout),
        String::from_utf8_lossy(&cancel_out.stderr)
    );
    let cancel_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-cancel"]);
    let cancel_node = cancel_batch["items"][0]["node_uuid"].as_str().expect("cancel node").to_string();
    let cancel_run = cancel_batch["items"][0]["run_uuid"].as_str().expect("cancel run").to_string();
    let terminal = cancel_batch["items"][0]["terminal"]
        .as_str()
        .unwrap_or_else(|| panic!("cancel terminal missing: {cancel_batch}"))
        .to_string();
    wait_until("cmd running", 10, || {
        let state = core_state(&s);
        state["nodes"][&cancel_node]["state"] == "active"
    });
    let runtime_no_claim = json!([{
        "prompt": "inspect",
        "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
    }]);
    let blocked =
        torcho(&s, &["--json", "dispatch", &repo_s, "req-runtime-blocked", "--items", &runtime_no_claim.to_string()]);
    assert_eq!(blocked.status.code(), Some(12), "runtime New without claim cannot overlap an active cmd item");
    assert!(
        String::from_utf8_lossy(&blocked.stderr).contains("active batch item"),
        "{}",
        String::from_utf8_lossy(&blocked.stderr)
    );
    s.json(&["kill", &terminal]);
    wait_until("cmd cancel settles", 20, || {
        let out = torcho(&s, &["--json", "get", &cancel_run]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "cancelled")
    });
    let cancel_detail = torcho_ok(&s, &["--json", "get", &cancel_run]);
    assert_eq!(cancel_detail["ended"], true, "{cancel_detail}");
    assert_eq!(cancel_detail["outcome"], "cancelled", "{cancel_detail}");
    assert_eq!(cancel_detail["failure_reason"], "cancelled", "{cancel_detail}");
}

#[test]
fn dispatch_input_forms_stdin_runtime_nodes_and_legacy_verbs() {
    let (s, repo, workspaces) = setup(1);
    let ws = workspaces[0].clone();
    let repo_s = repo.display().to_string();
    let help = torcho(&s, &["--help"]);
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(!help_text.contains("delegate"), "help must not list delegate: {help_text}");
    assert!(
        !help_text.lines().any(|line| line.trim_start().starts_with("batch")),
        "help must not list batch: {help_text}"
    );
    assert!(!torcho(&s, &["delegate", &repo_s, "demo", "leaf-a"]).status.success());
    assert!(!torcho(&s, &["batch", "req"]).status.success());

    let before = core_state(&s);
    let mixed = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-mixed", "--items", r#"[{"cmd":"true"}]"#, "--task", "direct:also"],
    );
    assert_eq!(mixed.status.code(), Some(12), "mixed forms refused with 12");
    let conflict = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-conflict", "--items", r#"[{"cmd":"true","to":"executor-1"}]"#],
    );
    assert_eq!(conflict.status.code(), Some(12));
    let missing = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing", "--items", "[]"]);
    assert_eq!(missing.status.code(), Some(12));
    assert_eq!(core_state(&s), before, "refused input forms leave zero side effects");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-mixed"]).status.code(), Some(3));

    let ready_program = r#"sh -c 'stty -echo; printf "\033]7501;state=idle\033\\"; sleep 30'"#;
    let stdin_items = json!([{
        "prompt": "inspect",
        "overrides": {"worktree_uuid": ws, "program": ready_program}
    }])
    .to_string();
    let mut child = s
        .program(torcho_bin())
        .args(["--json", "dispatch", &repo_s, "req-stdin", "--items-file", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn torcho");
    use std::io::Write;
    child.stdin.as_mut().expect("stdin").write_all(stdin_items.as_bytes()).expect("write items");
    let out = child.wait_with_output().expect("wait torcho");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={} state={} terminals={:?}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
        core_state(&s),
        std::fs::read_to_string(s.root.join("state/herdr-core/test/terminals.json")).unwrap_or_default()
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("stdin dispatch json");
    assert_eq!(result["outcome"], "committed", "{result}");
    let node_uuid = result["items"][0]["node_uuid"].as_str().expect("runtime node").to_string();
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-stdin"]);
    assert!(batch["items"][0].get("task").is_none(), "runtime node has no task identity: {batch}");
    let state = core_state(&s);
    assert!(state["nodes"].get(&node_uuid).is_some(), "runtime node exists: {node_uuid}");
    assert!(
        state["batches"]["records"]
            .as_object()
            .is_some_and(|records| records.values().any(|record| record["items"][0].get("task").is_none())),
        "batch audit keeps runtime node without task: {state}"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", &terminal]);
    }
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-stdin", "--items", &stdin_items]);
    assert!(
        replay.status.success(),
        "same request id and content replays: stdout={} stderr={}",
        String::from_utf8_lossy(&replay.stdout),
        String::from_utf8_lossy(&replay.stderr)
    );
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("replay json");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    // Same request id with changed content is an idempotency conflict refusal.
    let changed = json!([{
        "prompt": "changed",
        "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
    }]);
    let conflict = torcho(&s, &["--json", "dispatch", &repo_s, "req-stdin", "--items", &changed.to_string()]);
    assert_eq!(conflict.status.code(), Some(12), "changed content conflicts on request_id");
    let mixed_get = torcho(&s, &["--json", "get", "--batch", "req-stdin", &node_uuid]);
    assert!(!mixed_get.status.success(), "get --batch and run ids are mutually exclusive");
}

fn seed_fork_source(s: &Session, workspace_id: &str, agent: &str) {
    assert!(s.hc(&["server", "stop"]).status.success());
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(json!({"format_version": 4}));
    doc["agents"]["source-agent-0000000000000000000"] = json!({
        "agent_uuid": "source-agent-0000000000000000000",
        "handle": "executor-source",
        "display_name": "executor (source)",
        "revision": 0,
        "state": "idle",
        "parent_agent_uuid": null,
        "worktree_uuid": workspace_id,
        "node_queue": [],
        "inbox": [],
        "revocation_epoch": 0,
        "sandbox_state": {"state": "disabled"},
        "window_mode": "visible",
        "terminal_address": null,
        "session": {
            "agent": agent,
            "native_session_id": "session-123",
            "provider": "anthropic",
            "model": "claude",
            "account_home": "/tmp"
        }
    });
    doc["worktree_bindings"][workspace_id] = json!("source-agent-0000000000000000000");
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode")).expect("write state");
    start(&s);
}

#[test]
fn dispatch_to_reuses_agent_and_serializes_and_fork_creates_child_worktree() {
    let (s, repo, workspaces) = setup(2);
    let w1 = workspaces[0].clone();
    let w2 = workspaces[1].clone();
    let repo_s = repo.display().to_string();
    let first = json!([{
        "task": {"source": "direct", "task_key": "seed-task"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": w1, "program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let seed_out = torcho(&s, &["--json", "dispatch", &repo_s, "req-seed", "--items", &first.to_string()]);
    assert_eq!(
        seed_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&seed_out.stdout),
        String::from_utf8_lossy(&seed_out.stderr)
    );
    let seeded = torcho_ok(&s, &["--json", "get", "--batch", "req-seed"]);
    let agent_uuid = seeded["items"][0]["agent_uuid"].as_str().expect("seed agent").to_string();
    wait_until("seed node completes", 20, || {
        let state = core_state(&s);
        state["agents"][&agent_uuid]["state"] == "idle"
            && seeded["items"][0]["node_uuid"].as_str().is_some_and(|node| state["nodes"][node]["state"] == "completed")
    });
    let state_before = core_state(&s);
    let agents_before = state_before["agents"].as_object().map(|map| map.len()).unwrap_or(0);
    let workspaces_before =
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0);
    let queued = json!([
        {
            "task": {"source": "direct", "task_key": "to-1"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "to": "executor-1",
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "to-2"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "to": "executor-1",
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        }
    ]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-to", "--items", &queued.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let to_result: Value = serde_json::from_slice(&out.stdout).expect("to dispatch json");
    assert_eq!(to_result["items"].as_array().map(Vec::len), Some(2), "{to_result}");
    let to_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-to"]);
    let node1 = to_batch["items"][0]["node_uuid"].as_str().expect("node1").to_string();
    let node2 = to_batch["items"][1]["node_uuid"].as_str().expect("node2").to_string();
    assert_eq!(to_batch["items"][0]["agent_uuid"], agent_uuid.as_str(), "to reuses the existing agent");
    assert_eq!(to_batch["items"][1]["agent_uuid"], agent_uuid.as_str(), "to reuses the existing agent");
    assert_eq!(
        core_state(&s)["agents"].as_object().map(|map| map.len()).unwrap_or(0),
        agents_before,
        "to creates no agent"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before,
        "to creates no worktree"
    );
    wait_until("to queue serializes and both complete", 30, || {
        let state = core_state(&s);
        state["nodes"][&node1]["state"] == "completed" && state["nodes"][&node2]["state"] == "completed"
    });
    let queue = &core_state(&s)["agents"][&agent_uuid]["node_queue"];
    assert!(queue.as_array().is_none_or(Vec::is_empty), "queue drained: {queue}");

    seed_fork_source(&s, &w2, "claude");
    assert_eq!(
        torcho(
            &s,
            &["--json", "dispatch", &repo_s, "req-fork-unknown", "--fork", "no-such-agent", "--default-worktree", &w2]
        )
        .status
        .code(),
        Some(12),
        "unknown fork source fails closed"
    );
    let folder_before =
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0);
    let fork_items = json!([{
        "task": {"source": "direct", "task_key": "fork-task"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "fork": "executor-source",
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-fork", "--items", &fork_items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let fork_result: Value = serde_json::from_slice(&out.stdout).expect("fork dispatch json");
    let child_agent = fork_result["items"][0]["agent_uuid"].as_str().expect("child agent").to_string();
    let child_worktree = fork_result["items"][0]["worktree_uuid"].as_str().expect("child worktree").to_string();
    assert_ne!(child_agent, "source-agent-0000000000000000000", "fork creates a new agent");
    assert_ne!(child_worktree, w2, "fork creates a new worktree");
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0),
        folder_before + 1,
        "fork allocates exactly one new worktree"
    );
    let state = core_state(&s);
    assert_eq!(state["agents"][&child_agent]["parent_agent_uuid"], "source-agent-0000000000000000000", "{state}");
    assert_eq!(state["agents"][&child_agent]["session"]["native_session_id"], "session-123", "{state}");
    let source = state["agents"]["source-agent-0000000000000000000"].clone();
    assert_eq!(source["worktree_uuid"], w2.as_str(), "fork leaves the source agent worktree unchanged");

    let workspaces_before_failure =
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0);
    let failing_fork = json!([
        {
            "task": {"source": "direct", "task_key": "fork-cleanup"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "fork": "executor-source",
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "bad-new"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"worktree_uuid": w1}
        }
    ]);
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-fork-cleanup", "--items", &failing_fork.to_string()]);
    assert_eq!(
        failed.status.code(),
        Some(12),
        "later invalid item refuses the batch: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
    wait_until("fork worktree cleanup", 10, || {
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0)
            == workspaces_before_failure
    });
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-fork-cleanup"]).status.code(), Some(3));
}

#[test]
fn dispatch_new_without_worktree_uuid_auto_creates_and_cleans_up_on_failure() {
    let (s, repo, workspaces) = setup(1);
    let repo_s = repo.display().to_string();
    let existing = workspaces[0].clone();
    let worktree_root = s.root.join("worktrees").canonicalize().unwrap();
    let repos_before = torcho_ok(&s, &["--json", "workspace", "ls"])["repos"]
        .as_array()
        .map(|list| list.len())
        .unwrap_or(0);
    let workspaces_before = torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"]
        .as_array()
        .map(|list| list.len())
        .unwrap_or(0);
    let items = json!([{
        "task": {"source": "direct", "task_key": "auto-new"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-new", "--items", &items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("auto new dispatch json");
    let created_worktree = result["items"][0]["worktree_uuid"].as_str().expect("auto worktree").to_string();
    assert_ne!(created_worktree, existing, "omitted worktree_uuid creates a fresh worktree");
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before + 1,
        "auto New allocates exactly one new worktree"
    );
    let state = core_state(&s);
    assert!(
        state["workspaces"].get(&created_worktree).is_some()
            || state["agents"].as_object().is_some_and(|agents| agents
                .values()
                .any(|agent| { agent["worktree_uuid"] == created_worktree.as_str() })),
        "auto-created worktree is recorded: {state}"
    );
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-new", "--items", &items.to_string()]);
    assert_eq!(
        replay.status.code(),
        Some(0),
        "auto New replay: stdout={} stderr={}",
        String::from_utf8_lossy(&replay.stdout),
        String::from_utf8_lossy(&replay.stderr)
    );
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("auto new replay json");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    assert_eq!(
        replay_json["items"][0]["worktree_uuid"].as_str(),
        Some(created_worktree.as_str()),
        "replay reuses the original auto-created worktree: {replay_json}"
    );
    assert_eq!(
        replay_json["items"][0]["node_uuid"].as_str(),
        result["items"][0]["node_uuid"].as_str(),
        "replay reuses the original node: {replay_json}"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before + 1,
        "auto New replay must not create a second worktree"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", &terminal]);
    }

    let count_before_failure =
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0);
    let failing = json!([
        {
            "task": {"source": "direct", "task_key": "auto-clean-1"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "auto-clean-2"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"accept": "true"}
        }
    ]);
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-clean", "--items", &failing.to_string()]);
    assert_eq!(failed.status.code(), Some(12), "{}", String::from_utf8_lossy(&failed.stderr));
    wait_until("auto-created worktrees cleaned up", 10, || {
        torcho_ok(&s, &["--json", "workspace", "ls"])["workspaces"].as_array().map(|list| list.len()).unwrap_or(0)
            == count_before_failure
    });
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-auto-clean"]).status.code(), Some(3));
    let after_failure = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(
        after_failure["repos"].as_array().map(Vec::len),
        Some(repos_before),
        "failed batch keeps the repository registration: {after_failure}"
    );
    let retry = json!([{
        "task": {"source": "direct", "task_key": "auto-retry"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-retry", "--items", &retry.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("retry dispatch json");
    let retried = result["items"][0]["worktree_uuid"].as_str().expect("retried worktree");
    let after_retry = torcho_ok(&s, &["--json", "workspace", "ls"]);
    assert_eq!(
        after_retry["repos"].as_array().map(Vec::len),
        Some(repos_before),
        "retry reuses the registration: {after_retry}"
    );
    let retried_path = after_retry["workspaces"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["workspace_id"] == retried))
        .and_then(|ws| ws["path"].as_str())
        .expect("retried workspace path");
    assert_eq!(
        Path::new(retried_path).strip_prefix(&worktree_root).unwrap().components().count(),
        2,
        "retry path has one repository segment: {retried_path}"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", &terminal]);
    }
}

#[test]
fn parse_errors_under_json_are_usage_envelopes_and_plain_errors_keep_clap_text() {
    let s = Session::new();
    for words in
        [&["--json", "group", "send"][..], &["group", "roster", "--json"][..], &["--json", "group", "roster"][..]]
    {
        let out = torcho(&s, words);
        assert_eq!(out.status.code(), Some(2), "{words:?}: {}", String::from_utf8_lossy(&out.stderr));
        assert!(out.stdout.is_empty(), "{words:?}: {}", String::from_utf8_lossy(&out.stdout));
        let err: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
            panic!("{words:?} wrote no usage envelope ({error}): {}", String::from_utf8_lossy(&out.stderr))
        });
        assert_eq!(err["error"]["kind"], "usage", "{words:?}: {err}");
        assert_eq!(err["error"]["hint"], "see `torcho --help`", "{words:?}: {err}");
        let message = err["error"]["message"].as_str().expect("usage message");
        assert!(message.contains("required arguments"), "{words:?}: {err}");
        assert!(!message.contains("--json"), "usage text is not an option to repeat: {words:?}: {err}");
    }
    let missing_author = torcho(&s, &["--json", "group", "send"]);
    let err: Value = serde_json::from_slice(&missing_author.stderr).expect("usage envelope");
    let message = err["error"]["message"].as_str().expect("usage message");
    assert!(message.contains("--author") && message.contains("BOARD_ID"), "{err}");

    for words in [&["group", "send"][..], &["group", "send", "--", "--json"][..]] {
        let plain = torcho(&s, words);
        assert_eq!(plain.status.code(), Some(2), "{words:?}");
        assert!(plain.stdout.is_empty(), "{words:?}");
        let text = String::from_utf8_lossy(&plain.stderr).into_owned();
        assert!(text.contains("Usage: torcho group send --author <AUTHOR> <BOARD_ID>"), "{words:?}: {text}");
    }

    for words in [&["--version"][..], &["group", "send", "--help"][..], &["--json", "group", "send", "--help"][..]] {
        let shown = torcho(&s, words);
        assert_eq!(shown.status.code(), Some(0), "{words:?}: {}", String::from_utf8_lossy(&shown.stderr));
        assert!(!shown.stdout.is_empty() && shown.stderr.is_empty(), "{words:?}");
    }
}

#[test]
fn an_argv_json_after_the_separator_stays_the_programs_and_dispatch_refusals_name_their_forms() {
    let s = Session::new();
    let program_owns_it = torcho(&s, &["dispatch", "/repo", "req", "--bad-option", "--", "prog", "--json"]);
    assert_eq!(program_owns_it.status.code(), Some(2), "{}", String::from_utf8_lossy(&program_owns_it.stderr));
    let text = String::from_utf8_lossy(&program_owns_it.stderr).into_owned();
    assert!(
        text.starts_with("error: unexpected argument") && !text.contains('{'),
        "a program's --json does not select torcho JSON: {text}"
    );
    let asked = torcho(&s, &["--json", "dispatch", "/repo", "req", "--bad-option", "--", "prog", "--json"]);
    assert_eq!(asked.status.code(), Some(2));
    let err: Value = serde_json::from_slice(&asked.stderr).expect("usage envelope");
    assert_eq!(err["error"]["kind"], "usage", "{err}");

    for words in [
        &["--json", "dispatch"][..],
        &["--json", "dispatch", "/repo", "req"][..],
        &["--json", "dispatch", "/repo", "--", "--json"][..],
    ] {
        let out = torcho(&s, words);
        assert_eq!(out.status.code(), Some(12), "pre-commit refusal keeps exit 12: {words:?}");
        assert!(out.stdout.is_empty(), "{words:?}");
        let err: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
            panic!("{words:?} wrote no refusal envelope ({error}): {}", String::from_utf8_lossy(&out.stderr))
        });
        assert_eq!(err["status"], "refused", "{words:?}: {err}");
        assert_eq!(err["error"]["kind"], "invalid_params", "{words:?}: {err}");
        assert_eq!(err["error"]["hint"], "see `torcho dispatch --help`", "{words:?}: {err}");
    }
}
