#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, start, torcho_bin, workspace_create_with};
use common::*;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git").args(args).current_dir(dir).output().expect("git executes");
    assert!(out.status.success(), "git {args:?} failed in {}: {}", dir.display(), String::from_utf8_lossy(&out.stderr));
}

fn torcho_cmd(s: &Session) -> Command {
    s.program(torcho_bin())
}

fn torcho_raw(s: &Session, args: &[&str]) -> Output {
    torcho_cmd(s).args(args).output().expect("torcho executes")
}

fn torcho_ok(s: &Session, args: &[&str]) -> Value {
    let out = torcho_raw(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("invalid json from torcho {args:?}: {e}: {}", String::from_utf8_lossy(&out.stdout)))
}

fn provisioned_session() -> (Session, PathBuf, PathBuf) {
    let mut s = Session::new();
    let worktrees = s.root.join("worktrees");
    let shared = s.root.join("shared");
    std::fs::create_dir_all(&worktrees).unwrap();
    std::fs::create_dir_all(shared.join("datasets")).unwrap();
    std::fs::write(shared.join("datasets/corpus.txt"), "shared-data\n").unwrap();
    std::fs::create_dir_all(shared.join("results")).unwrap();

    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("TORCHO_COORDINATOR_TOKEN".into(), COORDINATOR.into()));
    s.env.push(("TORCHO_WORKTREE_ROOT".into(), worktrees.display().to_string()));
    s.env.push(("TORCHO_SHARED_ROOT".into(), shared.display().to_string()));

    let repo = s.root.join("repo");
    std::fs::create_dir_all(repo.join(".torcho")).unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::create_dir_all(repo.join("other")).unwrap();
    git(&repo, &["init", "-q", "-b", "main"]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);

    std::fs::write(repo.join(".gitignore"), "datasets\nresults\n.env.local\n*.tmp\n").unwrap();
    std::fs::write(repo.join("Cargo.toml"), "[package]\nname = \"demo\"\nversion = \"0.1.0\"\n").unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn ok() -> bool { true }\n").unwrap();
    std::fs::write(repo.join("other/big.txt"), "not-in-sparse-scope\n").unwrap();
    std::fs::write(repo.join(".env.local"), "APP_MODE=test\n").unwrap();
    std::fs::write(
        repo.join(".torcho/provisioning.toml"),
        r#"version = 1

[checkout]
mode = "full"
read_only_paths = ["Cargo.toml"]

[[env]]
name = "TORCHO_DATASET_DIR"
root = "shared"
source = "datasets"

[[paths]]
path = "datasets"
mode = "shared"
root = "shared"
source = "datasets"

[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"

[[paths]]
path = ".env.local"
mode = "copy"
root = "main_checkout"
source = ".env.local"
"#,
    )
    .unwrap();
    git(&repo, &["add", ".gitignore", "Cargo.toml", "src/lib.rs", "other/big.txt", ".torcho/provisioning.toml"]);
    git(&repo, &["commit", "-qm", "init"]);

    start(&s);
    (s, repo, shared)
}

#[test]
fn workspace_domain_is_retired_and_worktree_help_lists_target_verbs() {
    let (s, _repo, _shared) = provisioned_session();
    let removed = torcho_raw(&s, &["workspace", "--help"]);
    assert_eq!(removed.status.code(), Some(2), "workspace must be rejected before RPC");
    assert!(removed.stdout.is_empty(), "removed workspace help must not print to stdout");

    let worktree_help = torcho_raw(&s, &["worktree", "--help"]);
    assert!(worktree_help.status.success());
    let help_text = String::from_utf8_lossy(&worktree_help.stdout);
    for expected in ["list", "show", "preflight", "merge", "remove"] {
        assert!(help_text.contains(expected), "worktree --help missing {expected}: {help_text}");
    }
    for retired in ["create", "provision-plan", "cleanup-output"] {
        assert!(!help_text.contains(retired), "worktree --help must omit {retired}: {help_text}");
    }
}

#[test]
fn worktree_merge_keeps_the_worktree_until_explicit_remove() {
    let (s, repo, _shared) = provisioned_session();
    let repo_s = repo.display().to_string();
    let created = workspace_create_with(
        &s,
        json!({
            "checkout": repo_s,
            "name": "ws-merge",
            "branch": "feat/merge",
            "base": "main",
            "run_id": "run-merge",
        }),
    );
    let ws_handle = created["handle"].as_str().unwrap().to_string();
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());
    git(&ws_path, &["config", "user.email", "t@t.t"]);
    git(&ws_path, &["config", "user.name", "t"]);
    std::fs::write(ws_path.join("merged.txt"), "merged\n").unwrap();
    git(&ws_path, &["add", "merged.txt"]);
    git(&ws_path, &["commit", "-qm", "work"]);

    let merged = torcho_ok(&s, &["worktree", "merge", &ws_handle, "--json"]);
    assert_eq!(merged["handle"], ws_handle);
    assert_eq!(std::fs::read_to_string(repo.join("merged.txt")).unwrap(), "merged\n");
    assert!(ws_path.exists(), "merge must not remove the worktree implicitly");

    let removed = torcho_ok(&s, &["worktree", "remove", &ws_handle, "main", "--json"]);
    assert_eq!(removed["handle"], ws_handle);
    assert!(!ws_path.exists(), "explicit worktree remove deletes the worktree");
}

#[test]
fn worktree_list_show_preflight_and_remove_e2e() {
    let (s, repo, shared) = provisioned_session();
    let repo_s = repo.display().to_string();

    let created = workspace_create_with(
        &s,
        json!({
            "checkout": repo_s,
            "name": "ws-a",
            "branch": "feat/a",
            "base": "main",
            "run_id": "run-a",
        }),
    );
    let ws_id = created["workspace_id"].as_str().unwrap().to_string();
    let ws_handle = created["handle"].as_str().unwrap().to_string();
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());

    assert_eq!(created["reused"], false);
    assert_eq!(created["provisioning"]["checkout_mode"], "full");
    assert_eq!(created["provisioning"]["worktree_uuid"], ws_id);
    assert!(!ws_path.join(".worktree.json").exists(), "worktree root must never contain .worktree.json");
    assert_eq!(std::fs::read_to_string(ws_path.join(".env.local")).unwrap(), "APP_MODE=test\n");

    let listed = torcho_ok(&s, &["worktree", "list", "--json"]);
    assert!(
        listed["worktrees"].as_array().unwrap().iter().any(|row| row["handle"] == ws_handle),
        "worktree list includes the created worktree: {listed}"
    );
    let shown = torcho_ok(&s, &["worktree", "show", &ws_handle, "--json"]);
    assert_eq!(shown["handle"], ws_handle);
    assert_eq!(shown["name"], "ws-a");

    let output_record = &created["provisioning"]["per_task_outputs"][0];
    let output_path = PathBuf::from(output_record["output_path"].as_str().unwrap());
    assert_eq!(output_record["partition_key"], "run-a");
    std::fs::write(ws_path.join("results/artifact.txt"), "run-a-result\n").unwrap();
    assert_eq!(std::fs::read_to_string(output_path.join("artifact.txt")).unwrap(), "run-a-result\n");

    let preflight = torcho_ok(&s, &["worktree", "preflight", &ws_id, "--json"]);
    assert_eq!(preflight["handle"], ws_handle);
    assert_eq!(preflight["state"], "retained");
    let gates = preflight["preflight"].as_array().expect("six preflight gates");
    assert_eq!(
        gates.iter().map(|gate| gate["name"].as_str().unwrap()).collect::<Vec<_>>(),
        ["uncommitted", "ignored", "unmerged", "git lock", "occupancy", "barrier"]
    );
    assert!(gates.iter().all(|gate| gate["blocked"] == false), "{preflight}");
    assert!(gates[5]["fact"].as_str().unwrap().contains(".recovery-barrier.json"), "{preflight}");

    let removed = torcho_ok(&s, &["worktree", "remove", &ws_handle, "main", "--json"]);
    assert_eq!(removed["handle"], ws_handle);
    assert!(!ws_path.exists(), "git worktree remove must remove the worktree directory");
    assert_eq!(
        std::fs::read_to_string(shared.join("datasets/corpus.txt")).unwrap(),
        "shared-data\n",
        "shared root must remain intact after worktree removal"
    );
    assert_eq!(
        std::fs::read_to_string(output_path.join("artifact.txt")).unwrap(),
        "run-a-result\n",
        "per-task output must be preserved by default after worktree removal"
    );
}

#[test]
fn worktree_preflight_reports_ignored_blockers_and_refuses_on_barrier() {
    let (s, repo, _shared) = provisioned_session();
    let repo_s = repo.display().to_string();
    let created = workspace_create_with(
        &s,
        json!({
            "checkout": repo_s,
            "name": "ws-preflight",
            "branch": "feat/preflight",
            "base": "main",
            "run_id": "run-preflight",
        }),
    );
    let ws_id = created["workspace_id"].as_str().unwrap().to_string();
    let ws_handle = created["handle"].as_str().unwrap().to_string();
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());

    std::fs::write(ws_path.join("undeclared.tmp"), "rogue\n").unwrap();
    let blocked = torcho_ok(&s, &["worktree", "preflight", &ws_handle, "--json"]);
    let gates = blocked["preflight"].as_array().expect("six preflight gates");
    assert_eq!(gates.len(), 6, "{blocked}");
    let ignored = gates.iter().find(|gate| gate["name"] == "ignored").expect("ignored gate");
    assert_eq!(ignored["blocked"], true, "{blocked}");
    assert!(ignored["fact"].as_str().is_some_and(|fact| fact.contains("undeclared.tmp")), "{blocked}");
    assert_eq!(gates.iter().filter(|gate| gate["blocked"] == true).count(), 1, "{blocked}");
    std::fs::remove_file(ws_path.join("undeclared.tmp")).unwrap();

    git(&repo, &["checkout", "--detach"]);
    let barrier = s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json");
    std::fs::create_dir_all(barrier.parent().unwrap()).unwrap();
    std::fs::write(&barrier, "{}").unwrap();
    let out = torcho_raw(&s, &["worktree", "preflight", &ws_id, "--json"]);
    assert!(!out.status.success(), "barrier must refuse preflight before target resolution");
    let error: Value = serde_json::from_slice(&out.stderr).expect("json error");
    assert_eq!(error["error"]["kind"], "recovery_required", "{error}");
    assert!(
        error["error"]["message"].as_str().is_some_and(|message| message.contains(".recovery-barrier.json")),
        "{error}"
    );
    std::fs::remove_file(&barrier).unwrap();
}

#[test]
fn workspace_create_rpc_sparse_mode_checks_out_only_write_domain_and_read_only_paths() {
    let (s, repo, _shared) = provisioned_session();
    let repo_s = repo.display().to_string();

    let created = workspace_create_with(
        &s,
        json!({
            "checkout": repo_s,
            "name": "ws-sparse",
            "branch": "feat/sparse",
            "base": "main",
            "checkout_mode": "sparse",
            "run_id": "run-sparse",
            "write_domains": ["src"],
        }),
    );
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());
    assert_eq!(created["provisioning"]["checkout_mode"], "sparse");
    assert!(ws_path.join("src/lib.rs").exists(), "write domain file must be checked out");
    assert!(ws_path.join("Cargo.toml").exists(), "declared read_only_path must be checked out");
    assert!(!ws_path.join("other/big.txt").exists(), "excluded path must not be checked out in sparse mode");
}

#[test]
fn cli_help_and_openrpc_discover_expose_worktree_methods_without_changing_hc() {
    let (s, _repo, _shared) = provisioned_session();

    let worktree_help = torcho_raw(&s, &["worktree", "--help"]);
    assert!(worktree_help.status.success());
    let help_text = String::from_utf8_lossy(&worktree_help.stdout);
    for expected in ["list", "show", "preflight", "merge", "remove"] {
        assert!(help_text.contains(expected), "worktree --help missing {expected}: {help_text}");
    }
    assert!(!help_text.contains("create"), "worktree --help must omit create: {help_text}");
    assert!(!help_text.contains("provision-plan"), "worktree --help must omit provision-plan: {help_text}");
    assert!(!help_text.contains("cleanup-output"), "worktree --help must omit cleanup-output: {help_text}");

    let hc_help = s.cmd().arg("--help").output().expect("hc --help runs");
    assert!(hc_help.status.success());
    let hc_text = String::from_utf8_lossy(&hc_help.stdout);
    assert!(!hc_text.contains("workspace"), "hc must not expose torcho workspace commands: {hc_text}");

    let mut conn = s.connect();
    let discover = conn.call(1, "rpc.discover", json!({}));
    let methods: Vec<&str> =
        discover["result"]["methods"].as_array().unwrap().iter().map(|m| m["name"].as_str().unwrap()).collect();
    for method in [
        "workspace.create",
        "workspace.list",
        "workspace.preflight_batch",
        "workspace.merge",
        "workspace.remove",
    ] {
        assert!(methods.contains(&method), "workspace.* RPC {method} must remain registered");
    }
    assert!(!methods.contains(&"workspace.provision_plan"), "rpc.discover must omit retired workspace.provision_plan");
    assert!(!methods.contains(&"workspace.cleanup_output"), "rpc.discover must omit retired workspace.cleanup_output");
}
