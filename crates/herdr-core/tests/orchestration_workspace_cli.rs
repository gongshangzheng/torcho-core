#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, start, torcho_bin};
use common::*;
use herdr_core::orchestration::workspace::{DiscardAuthorization, RetentionPolicy, sign_discard_authorization};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const DISCARD_KEY: &str = "wave4-cli-discard-signing-key";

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

fn torcho_err(s: &Session, args: &[&str]) -> Value {
    let out = torcho_raw(s, args);
    assert!(
        !out.status.success(),
        "expected torcho {args:?} to fail, got stdout={}",
        String::from_utf8_lossy(&out.stdout)
    );
    serde_json::from_slice(&out.stderr).unwrap_or_else(|e| {
        panic!("invalid error json from torcho {args:?}: {e}: {}", String::from_utf8_lossy(&out.stderr))
    })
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
    s.env.push(("TORCHO_DISCARD_SIGNING_KEY".into(), DISCARD_KEY.into()));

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
fn workspace_provision_plan_cli_is_retired_while_rpc_stays_discoverable() {
    let (s, _repo, _shared) = provisioned_session();
    let out = torcho_raw(&s, &["workspace", "provision-plan", "/tmp/repo", "ws"]);
    assert!(!out.status.success(), "retired workspace provision-plan CLI must be rejected");
    let help = torcho_raw(&s, &["workspace", "--help"]);
    assert!(help.status.success());
    assert!(
        !String::from_utf8_lossy(&help.stdout).contains("provision-plan"),
        "workspace --help must not list the retired provision-plan command"
    );
}

#[test]
fn workspace_merge_remove_merges_then_preflights_and_removes_worktree() {
    let (s, repo, _shared) = provisioned_session();
    let repo_s = repo.display().to_string();
    let created = torcho_ok(
        &s,
        &["workspace", "create", &repo_s, "ws-merge", "feat/merge", "main", "--run-id", "run-merge", "--json"],
    );
    let ws_id = created["workspace_id"].as_str().unwrap().to_string();
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());
    git(&ws_path, &["config", "user.email", "t@t.t"]);
    git(&ws_path, &["config", "user.name", "t"]);
    std::fs::write(
        ws_path.join("merged.txt"),
        "merged
",
    )
    .unwrap();
    git(&ws_path, &["add", "merged.txt"]);
    git(&ws_path, &["commit", "-qm", "work"]);

    let merged = torcho_ok(&s, &["workspace", "merge", &ws_id, &repo_s, "--remove", "--json"]);
    assert_eq!(merged["workspace_id"], ws_id);
    assert_eq!(merged["removed"]["workspace_id"], ws_id);
    assert_eq!(std::fs::read_to_string(repo.join("merged.txt")).unwrap(), "merged\n");
    assert!(!ws_path.exists(), "merge --remove must remove the worktree after preflight");
}

#[test]
fn workspace_create_preflight_preserved_remove_and_cleanup_output_e2e() {
    let (s, repo, shared) = provisioned_session();
    let repo_s = repo.display().to_string();

    let created =
        torcho_ok(&s, &["workspace", "create", &repo_s, "ws-a", "feat/a", "main", "--run-id", "run-a", "--json"]);
    let ws_id = created["workspace_id"].as_str().unwrap().to_string();
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());
    let generation = created["generation"].as_u64().unwrap();

    assert_eq!(created["reused"], false);
    assert_eq!(created["provisioning"]["checkout_mode"], "full");
    assert_eq!(created["provisioning"]["worktree_uuid"], ws_id);
    assert!(!ws_path.join(".worktree.json").exists(), "worktree root must never contain .worktree.json");
    assert_eq!(std::fs::read_to_string(ws_path.join(".env.local")).unwrap(), "APP_MODE=test\n");

    let output_record = &created["provisioning"]["per_task_outputs"][0];
    let output_path = PathBuf::from(output_record["output_path"].as_str().unwrap());
    let base_path = output_record["base_path"].as_str().unwrap().to_string();
    assert_eq!(output_record["partition_key"], "run-a");
    std::fs::write(ws_path.join("results/artifact.txt"), "run-a-result\n").unwrap();
    assert_eq!(std::fs::read_to_string(output_path.join("artifact.txt")).unwrap(), "run-a-result\n");

    let preflight = torcho_ok(&s, &["workspace", "preflight", &ws_id, "main", "--json"]);
    assert!(
        preflight["items"].as_array().unwrap().iter().all(|i| i["blocked"] == false),
        "clean provisioned workspace should pass preflight: {preflight}"
    );
    let preserved = preflight["preserved"].as_array().unwrap();
    assert_eq!(preserved.len(), 2, "expected both datasets and results in preserved: {preflight}");
    assert!(preserved.iter().any(|l| l["worktree_rel_path"] == "datasets" && l["mode"] == "shared"));
    assert!(preserved.iter().any(|l| l["worktree_rel_path"] == "results" && l["mode"] == "per_task"));

    std::fs::write(ws_path.join("stray.tmp"), "untracked-ignored\n").unwrap();
    let blocked = torcho_ok(&s, &["workspace", "preflight", &ws_id, "main", "--json"]);
    let ignored_item = blocked["items"].as_array().unwrap().iter().find(|i| i["name"] == "ignored").unwrap();
    assert_eq!(ignored_item["blocked"], true);
    assert_eq!(ignored_item["kind"], "undeclared_ignored_present");
    std::fs::remove_file(ws_path.join("stray.tmp")).unwrap();

    let removed = torcho_ok(&s, &["workspace", "remove", &ws_id, "main", "--json"]);
    assert_eq!(removed["workspace_id"], ws_id);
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

    let output_path_s = output_path.display().to_string();
    let policy_json = serde_json::to_string(&RetentionPolicy {
        version: 1,
        allow_explicit_discard: true,
        label: "explicit-cleanup".into(),
    })
    .unwrap();

    let missing_auth =
        torcho_err(&s, &["workspace", "cleanup-output", &output_path_s, "--retention-policy", &policy_json, "--json"]);
    assert_eq!(missing_auth["error"]["kind"], "discard_authorization_missing");
    let msg = missing_auth["error"]["message"].as_str().unwrap();
    assert!(msg.contains("wait_reason=needs_authority"), "expected needs_authority wait reason: {missing_auth}");
    assert!(!msg.contains("needs_human"), "must never emit needs_human: {missing_auth}");
    assert!(output_path.join("artifact.txt").exists(), "refused cleanup must preserve output");

    let now = herdr_core::runtime::now_ms();
    let mut auth = DiscardAuthorization {
        authorization_id: "auth-wave4-1".into(),
        output_path: output_path_s.clone(),
        base_path,
        partition_key: "run-a".into(),
        worktree_uuid: ws_id.clone(),
        generation,
        policy_version: 1,
        cas_version: 0,
        issued_by: "owner".into(),
        issued_ms: now.saturating_sub(1_000),
        expires_ms: now + 600_000,
        revoked: false,
        signature_hex: String::new(),
    };
    sign_discard_authorization(&mut auth, DISCARD_KEY.as_bytes());
    let auth_file = s.root.join("discard-auth.json");
    std::fs::write(&auth_file, serde_json::to_vec(&auth).unwrap()).unwrap();
    let auth_arg = format!("@{}", auth_file.display());

    let cleaned = torcho_ok(
        &s,
        &[
            "workspace",
            "cleanup-output",
            &output_path_s,
            "--retention-policy",
            &policy_json,
            "--authorization",
            &auth_arg,
            "--json",
        ],
    );
    assert_eq!(cleaned["authorization_id"], "auth-wave4-1");
    assert_eq!(cleaned["worktree_uuid"], ws_id);
    assert!(!output_path.exists(), "authorized cleanup must delete target per-task directory");
    assert!(shared.join("datasets/corpus.txt").exists(), "shared root must remain untouched after per-task cleanup");
    let audit_path = PathBuf::from(cleaned["audit_path"].as_str().unwrap());
    assert!(audit_path.exists(), "cleanup must persist audit log");
}

#[test]
fn workspace_create_sparse_mode_checks_out_only_write_domain_and_read_only_paths() {
    let (s, repo, _shared) = provisioned_session();
    let repo_s = repo.display().to_string();

    let created = torcho_ok(
        &s,
        &[
            "workspace",
            "create",
            &repo_s,
            "ws-sparse",
            "feat/sparse",
            "main",
            "--checkout-mode",
            "sparse",
            "--run-id",
            "run-sparse",
            "--write-domain",
            "src",
            "--json",
        ],
    );
    let ws_path = PathBuf::from(created["path"].as_str().unwrap());
    assert_eq!(created["provisioning"]["checkout_mode"], "sparse");
    assert!(ws_path.join("src/lib.rs").exists(), "write domain file must be checked out");
    assert!(ws_path.join("Cargo.toml").exists(), "declared read_only_path must be checked out");
    assert!(!ws_path.join("other/big.txt").exists(), "excluded path must not be checked out in sparse mode");
}

#[test]
fn cli_help_and_openrpc_discover_expose_new_workspace_methods_without_changing_hc() {
    let (s, _repo, _shared) = provisioned_session();

    let ws_help = torcho_raw(&s, &["workspace", "--help"]);
    assert!(ws_help.status.success());
    let help_text = String::from_utf8_lossy(&ws_help.stdout);
    for expected in ["create", "preflight", "merge", "remove", "cleanup-output"] {
        assert!(help_text.contains(expected), "workspace --help missing {expected}: {help_text}");
    }
    assert!(!help_text.contains("provision-plan"), "workspace --help must omit provision-plan: {help_text}");

    let hc_help = s.cmd().arg("--help").output().expect("hc --help runs");
    assert!(hc_help.status.success());
    let hc_text = String::from_utf8_lossy(&hc_help.stdout);
    assert!(!hc_text.contains("workspace"), "hc must not expose torcho workspace commands: {hc_text}");

    let mut conn = s.connect();
    let discover = conn.call(1, "rpc.discover", json!({}));
    let methods: Vec<&str> =
        discover["result"]["methods"].as_array().unwrap().iter().map(|m| m["name"].as_str().unwrap()).collect();
    assert!(methods.contains(&"workspace.provision_plan"), "rpc.discover missing workspace.provision_plan");
    assert!(methods.contains(&"workspace.cleanup_output"), "rpc.discover missing workspace.cleanup_output");
}
