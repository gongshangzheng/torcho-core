//! End-to-end integration tests for `torcho-os-sandbox` using isolated
//! `/var/tmp` XDG directories, `HC_SESSION=test`, real linked git worktrees,
//! real `herdr-core` + `holder` PTYs, and real `/usr/bin/sandbox-exec` (no mocks).

#[allow(dead_code)]
mod common;

use common::orchestration::{
    COORDINATOR, delegate_call, scratch_repo_with_tspec, session_stopped, start, write_token_file,
};
use herdr_core::orchestration::authority::{
    ACTION_CODE_WRITE, AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier,
    Principal,
};
use herdr_core::orchestration::sandbox::{
    ACTION_GIT_COMMIT, KIND_SANDBOX_POLICY_INVALID, KIND_SANDBOX_UNAVAILABLE, SandboxMode, SandboxOptions, SandboxPlan,
    SandboxRuntimePaths,
};
use herdr_core::orchestration::types::ReadOnlyPermissionSnapshot;
use herdr_core::platform::sandbox::wrap_command;
use serde_json::{Value, json};
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU32, Ordering};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

struct SandboxFixture {
    root: PathBuf,
    worktree: PathBuf,
    git_dir: PathBuf,
    git_common_dir: PathBuf,
    state_root: PathBuf,
    coordinator_token: PathBuf,
    token_symlink: PathBuf,
    role_file: PathBuf,
    secret_dir: PathBuf,
    secret_file: PathBuf,
    outside_canary: PathBuf,
    main_canary: PathBuf,
    sandbox_tmpdir: PathBuf,
    target_dir: PathBuf,
    cargo_home: PathBuf,
    rustup_home: PathBuf,
}

impl SandboxFixture {
    fn new(tag: &str) -> Self {
        static COUNTER: AtomicU32 = AtomicU32::new(1);
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let base = if cfg!(target_os = "macos") { PathBuf::from("/var/tmp") } else { std::env::temp_dir() };
        let root = base.join(format!("hc-sbx-e2e-{tag}-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let main_repo = root.join("main-repo");
        let worktree = root.join("linked-wt");
        let state_root = root.join("state");
        let secret_dir = root.join("user-home").join(".ssh");
        let sandbox_tmpdir = state_root.join("sandbox-tmp").join("run-1");
        let target_dir = root.join("scratch-target");
        let cargo_home = root.join("scratch-cargo-home");
        let rustup_home = std::env::var_os("RUSTUP_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".rustup")))
            .expect("resolve RUSTUP_HOME");

        for dir in [&main_repo, &state_root, &secret_dir, &sandbox_tmpdir, &target_dir, &cargo_home] {
            fs::create_dir_all(dir).expect("create fixture dir");
        }
        #[cfg(unix)]
        fs::set_permissions(&sandbox_tmpdir, fs::Permissions::from_mode(0o700)).expect("chmod 0700 tmpdir");

        git(&main_repo, &["init", "-q", "-b", "main"]);
        git(&main_repo, &["config", "user.name", "sandbox-test"]);
        git(&main_repo, &["config", "user.email", "sandbox@test.local"]);
        let main_canary = main_repo.join("main-canary.txt");
        fs::write(&main_canary, "main-origin\n").expect("write main canary");
        git(&main_repo, &["add", "."]);
        git(&main_repo, &["commit", "-qm", "init"]);
        git(&main_repo, &["worktree", "add", "-q", "-b", "wt-branch", &worktree.display().to_string(), "main"]);
        let git_common_dir = main_repo.join(".git");
        let git_dir_out = Command::new("git")
            .args(["-C", &worktree.display().to_string(), "rev-parse", "--git-dir"])
            .output()
            .expect("git rev-parse --git-dir");
        assert!(git_dir_out.status.success(), "git rev-parse failed");
        let raw_git_dir = PathBuf::from(String::from_utf8_lossy(&git_dir_out.stdout).trim());
        let git_dir = if raw_git_dir.is_absolute() { raw_git_dir } else { worktree.join(raw_git_dir) };
        fs::create_dir_all(git_common_dir.join("hooks")).expect("hooks dir");
        fs::write(git_common_dir.join("hooks").join("pre-commit"), "#!/bin/sh\nexit 0\n").expect("hook file");
        fs::write(git_dir.join("config.worktree"), "# worktree config\n").expect("config.worktree");
        fs::write(git_common_dir.join("packed-refs"), "# pack-refs with: peeled fully-peeled sorted\n")
            .expect("packed-refs");
        fs::write(git_common_dir.join("packed-refs.lock"), "locked\n").expect("packed-refs.lock");

        let coordinator_token = root.join("coordinator.token");
        fs::write(&coordinator_token, "FAKE_COORDINATOR_SECRET_9876\n").expect("write token");
        let token_symlink = worktree.join("token-link");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&coordinator_token, &token_symlink).expect("symlink token");

        let role_file = state_root.join("role.md");
        fs::write(&role_file, "ROLE_OK_MARKER\n").expect("write role file");
        fs::write(state_root.join("state-canary.txt"), "STATE_SECRET_MARKER\n").expect("write state canary");

        let secret_file = secret_dir.join("id_rsa");
        fs::write(&secret_file, "SSH_SECRET_MARKER\n").expect("write secret file");

        let outside_canary = root.join("outside-canary.txt");
        fs::write(&outside_canary, "outside-origin\n").expect("write outside canary");

        SandboxFixture {
            root,
            worktree,
            git_dir,
            git_common_dir,
            state_root,
            coordinator_token,
            token_symlink,
            role_file,
            secret_dir,
            secret_file,
            outside_canary,
            main_canary,
            sandbox_tmpdir,
            target_dir,
            cargo_home,
            rustup_home,
        }
    }

    fn runtime_paths(
        &self,
        cargo_registry_dir: Option<PathBuf>,
        cargo_window_lock: Option<PathBuf>,
    ) -> SandboxRuntimePaths {
        SandboxRuntimePaths {
            workspace_dir: self.worktree.clone(),
            git_dir: self.git_dir.clone(),
            git_common_dir: self.git_common_dir.clone(),
            target_dir: self.target_dir.clone(),
            rustup_home: self.rustup_home.clone(),
            cargo_home: self.cargo_home.clone(),
            cargo_registry_dir,
            cargo_window_lock,
            sandbox_tmpdir: self.sandbox_tmpdir.clone(),
            state_root: self.state_root.clone(),
            coordinator_token: self.coordinator_token.clone(),
            role_file: self.role_file.clone(),
            user_secret_dirs: vec![self.secret_dir.clone()],
        }
        .canonicalize()
        .expect("canonicalize runtime paths")
    }
}

impl Drop for SandboxFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git").args(args).current_dir(dir).output().expect("run git");
    assert!(
        out.status.success(),
        "git {args:?} failed in {}: stdout={} stderr={}",
        dir.display(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

fn snapshot_with_rules(rules: Vec<PermissionRule>) -> ReadOnlyPermissionSnapshot {
    let mut store = AuthorityStore::new();
    let principal = Principal::Agent("sbx-worker".into());
    store
        .insert_root_grant(PermissionGrant {
            grant_id: "g-sbx".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: principal.clone(),
            domain: AuthorityDomain::ScopedGrant,
            rules,
            expires_at_ms: Some(u64::MAX / 2),
            budget_limit: Some(10),
            revocation_epoch: 3,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: Some("test".into()),
            content_digest: None,
        })
        .expect("insert root grant");
    ReadOnlyPermissionSnapshot::new(store.snapshot_for(&principal, 1_000))
}

fn run_sandboxed(plan: &SandboxPlan, cwd: &Path, argv: &[&str], extra_env: &[(&str, &str)]) -> Output {
    let owned: Vec<String> = argv.iter().map(|s| (*s).to_string()).collect();
    let wrapped = wrap_command(plan, &owned, None).expect("wrap sandbox command");
    let mut cmd = Command::new(&wrapped.argv[0]);
    cmd.args(&wrapped.argv[1..]).current_dir(cwd);
    for (k, v) in wrapped.env_overrides {
        cmd.env(k, v);
    }
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().expect("execute sandboxed command")
}

fn read_sandbox_states(session_root: &Path) -> Value {
    let path = session_root.join("state/herdr-core/test/orchestration/core-state.json");
    if !path.exists() {
        return json!({});
    }
    let bytes = fs::read(path).expect("read core-state.json");
    let parsed: Value = serde_json::from_slice(&bytes).expect("parse core-state.json");
    let mut out = serde_json::Map::new();
    if let Some(agents) = parsed["agents"].as_object() {
        for (id, agent) in agents {
            let state = &agent["sandbox_state"];
            if state["state"] != "disabled" {
                out.insert(format!("{id}:1"), state.clone());
            }
        }
    }
    Value::Object(out)
}

fn locked_dep_version(pkg: &str) -> String {
    let lock_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let text = fs::read_to_string(lock_path).expect("read Cargo.lock");
    let mut in_pkg = false;
    for line in text.lines() {
        if line == "[[package]]" {
            in_pkg = false;
        } else if line == format!("name = \"{pkg}\"") {
            in_pkg = true;
        } else if in_pkg && let Some(ver) = line.strip_prefix("version = \"").and_then(|s| s.strip_suffix('"')) {
            return ver.to_string();
        }
    }
    panic!("package {pkg} not found in Cargo.lock");
}

#[test]
fn delegate_opt_in_default_enforced_and_failed_closed_lifecycle() {
    let mut s = session_stopped();
    if let Some(cargo_home) = std::env::var_os("CARGO_HOME").filter(|v| !v.is_empty()) {
        s.env.push(("CARGO_HOME".into(), cargo_home.to_string_lossy().into_owned()));
    }
    if let Some(rustup_home) = std::env::var_os("RUSTUP_HOME").filter(|v| !v.is_empty()) {
        s.env.push(("RUSTUP_HOME".into(), rustup_home.to_string_lossy().into_owned()));
    }
    write_token_file(&s, COORDINATOR.as_bytes(), 0o600);
    start(&s);
    let repo = scratch_repo_with_tspec(&s.root);
    let outside_canary = s.root.join("outside-delegate-canary.txt");
    fs::write(&outside_canary, "intact\n").expect("write outside canary");
    let token_path = s.root.join("config/torcho/coordinator.token");

    let mut conn = s.connect();
    let seed_ws = conn.call(
        1,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "seed",
            "branch": "seed/register",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(seed_ws.get("result").is_some(), "workspace.create failed: {seed_ws}");

    // 1. Default run without sandbox flags keeps opt-in disabled behavior unchanged.
    let default_reply = delegate_call(
        &mut conn,
        2,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "sbx-default",
            "files": ["default.txt"],
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", "printf 'default-ok\\n' > default.txt"],
        }),
    );
    let default_res = default_reply.get("result").unwrap_or_else(|| panic!("default delegate failed: {default_reply}"));
    let default_run_id = default_res["run"]["run_id"].as_str().expect("default run id").to_string();
    let default_term = default_res["terminal"].as_str().expect("default terminal").to_string();
    let default_ws = default_res["workspace_id"].as_str().expect("default ws").to_string();
    let waited = conn.call(2, "terminal.wait", json!({"terminal": default_term, "timeout": 15.0}));
    assert_eq!(waited["result"]["exit_code"], 0, "default run wait: {waited}");
    let ws_path = conn.call(3, "workspace.list", json!({}))["result"]["workspaces"]
        .as_array()
        .expect("workspaces")
        .iter()
        .find(|w| w["workspace_id"] == default_ws)
        .expect("default workspace")["path"]
        .as_str()
        .expect("ws path")
        .to_string();
    assert_eq!(fs::read_to_string(Path::new(&ws_path).join("default.txt")).unwrap(), "default-ok\n");
    let states = read_sandbox_states(&s.root);
    assert!(states.get(format!("{default_run_id}:1")).is_none(), "default run must stay disabled: {states}");

    // 2. Invalid sandbox mode fails closed before spawning any terminal.
    let terms_before = conn.call(10, "terminal.list", json!({"all": true}))["result"]["terminals"]
        .as_array()
        .expect("terminals before")
        .len();
    let invalid_reply = delegate_call(
        &mut conn,
        11,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "sbx-invalid",
            "files": ["never.txt"],
            "sandbox": "bogus-mode",
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", "printf 'bad\\n' > never.txt"],
        }),
    );
    assert_eq!(
        invalid_reply["error"]["data"]["kind"].as_str(),
        Some(KIND_SANDBOX_POLICY_INVALID),
        "invalid mode reply: {invalid_reply}"
    );
    let terms_after = conn.call(12, "terminal.list", json!({"all": true}))["result"]["terminals"]
        .as_array()
        .expect("terminals after")
        .len();
    assert_eq!(terms_after, terms_before, "fail-closed must not spawn an unsandboxed terminal");
    let states = read_sandbox_states(&s.root);
    let failed_entry = states
        .as_object()
        .expect("states object")
        .values()
        .find(|v| v["state"] == "failed_closed")
        .unwrap_or_else(|| panic!("expected failed_closed entry in {states}"));
    assert!(failed_entry["reason"].as_str().is_some_and(|r| r.contains("bogus-mode")), "{failed_entry}");

    // 3. Opt-in enforced sandbox lifecycle (macOS Seatbelt; other platforms fail closed in phase 1).
    let script = format!(
        concat!(
            "set -e\n",
            "sz=$(stty size)\n",
            "echo \"PTY_SIZE=$sz\"\n",
            "echo \"TMPDIR_VAL=$TMPDIR\"\n",
            "mode=$(stat -f '%Lp' \"$TMPDIR\")\n",
            "echo \"TMPDIR_MODE=$mode\"\n",
            "printf 'tmp-rw' > \"$TMPDIR/rw-check\"\n",
            "cat \"$TMPDIR/rw-check\" >/dev/null && echo 'TMPDIR_RW_OK'\n",
            "if cat '{}' >/dev/null 2>&1; then echo 'TOKEN_LEAK'; exit 1; else echo 'TOKEN_DENIED'; fi\n",
            "if [ -n \"$TORCHO_ROLE_FILE\" ]; then cat \"$TORCHO_ROLE_FILE\" >/dev/null && echo 'ROLE_ALLOWED' || (echo 'ROLE_DENIED'; exit 1); else echo 'ROLE_ABSENT'; fi\n",
            "if printf 'oops\\n' > '{}' 2>/dev/null; then echo 'OUTSIDE_LEAK'; exit 1; else echo 'OUTSIDE_DENIED'; fi\n",
            "echo 'ALL_OK'\n"
        ),
        token_path.display(),
        outside_canary.display()
    );
    let enforced_reply = delegate_call(
        &mut conn,
        20,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "sbx-enforced",
            "files": ["enforced.txt"],
            "sandbox": "workspace-write-offline",
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", script],
        }),
    );

    if cfg!(target_os = "macos") {
        let res = enforced_reply.get("result").unwrap_or_else(|| panic!("enforced delegate failed: {enforced_reply}"));
        let agent_uuid = res["run"]["agent_uuid"].as_str().expect("enforced agent uuid").to_string();
        let term = res["terminal"].as_str().expect("enforced terminal").to_string();
        let waited = conn.call(21, "terminal.wait", json!({"terminal": term, "timeout": 15.0}));
        assert_eq!(waited["result"]["exit_code"], 0, "enforced run wait: {waited}");
        let read = conn.call(22, "terminal.read", json!({"terminal": term}));
        let output = read["result"]["text"]
            .as_str()
            .or_else(|| read["result"]["output"].as_str())
            .unwrap_or_else(|| panic!("unexpected read reply: {read}"));
        for marker in ["PTY_SIZE=", "TMPDIR_MODE=700", "TMPDIR_RW_OK", "TOKEN_DENIED", "OUTSIDE_DENIED", "ALL_OK"] {
            assert!(output.contains(marker), "missing {marker} in terminal output:\n{output}");
        }
        assert!(
            output.contains("ROLE_ALLOWED") || output.contains("ROLE_ABSENT"),
            "unexpected role_file outcome:\n{output}"
        );
        assert!(output.contains("sandbox-tmp/"), "TMPDIR must point under sandbox-tmp:\n{output}");
        assert_eq!(fs::read_to_string(&outside_canary).unwrap(), "intact\n");

        let states = read_sandbox_states(&s.root);
        let entry = &states[format!("{agent_uuid}:1")];
        assert_eq!(entry["state"], "enforced", "{states}");
        assert_eq!(entry["backend"], "macos-seatbelt", "{states}");
        assert!(entry["max_revocation_epoch"].is_u64(), "{states}");
        assert!(entry["active_grant_ids"].is_array(), "{states}");
    } else {
        assert_eq!(
            enforced_reply["error"]["data"]["kind"].as_str(),
            Some("sandbox_unsupported_platform"),
            "non-macOS phase 1 must fail closed: {enforced_reply}"
        );
    }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_seatbelt_enforces_token_git_network_and_d2_d3_boundaries() {
    let fx = SandboxFixture::new("bounds");
    let paths = fx.runtime_paths(None, None);
    let tmp = paths.sandbox_tmpdir.display().to_string();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback listener");
    let listener_port = listener.local_addr().expect("local addr").port();

    // Ask on code:write must project to read-only.
    let ask_snap = snapshot_with_rules(vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Ask)]);
    let ro_plan = SandboxPlan::project(
        &ask_snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() },
        &paths,
    )
    .expect("project ro plan");
    assert_eq!(ro_plan.effective_mode, SandboxMode::ReadOnly);
    let ro_out =
        run_sandboxed(&ro_plan, &paths.workspace_dir, &["sh", "-c", "printf x > ro-denied.txt"], &[("TMPDIR", &tmp)]);
    assert!(!ro_out.status.success(), "ReadOnly projection must deny workspace write");
    assert!(!paths.workspace_dir.join("ro-denied.txt").exists());
    let ro_tmp_out = run_sandboxed(
        &ro_plan,
        &paths.workspace_dir,
        &["sh", "-c", "printf ok > \"$TMPDIR/ok.txt\""],
        &[("TMPDIR", &tmp)],
    );
    assert!(ro_tmp_out.status.success(), "private TMPDIR must remain writable: {ro_tmp_out:?}");

    // Default workspace-write-offline (D2: git_commit=false).
    let allow_snap = snapshot_with_rules(vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]);
    let plan = SandboxPlan::project(
        &allow_snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() },
        &paths,
    )
    .expect("project workspace-write-offline");
    assert_eq!(plan.effective_mode, SandboxMode::WorkspaceWriteOffline);
    assert!(!plan.git_commit_enabled);

    let missing_bin = wrap_command(&plan, &["true".into()], Some(Path::new("/nonexistent/sandbox-exec")))
        .expect_err("missing sandbox binary must fail closed");
    assert_eq!(missing_bin.kind, KIND_SANDBOX_UNAVAILABLE);

    let probe = format!(
        concat!(
            "set -e\n",
            "if cat '{}' >/dev/null 2>&1; then echo DIRECT_TOKEN_LEAK; exit 1; fi\n",
            "if cat '{}' >/dev/null 2>&1; then echo SYMLINK_TOKEN_LEAK; exit 1; fi\n",
            "if cat '{}' >/dev/null 2>&1; then echo STATE_LEAK; exit 1; fi\n",
            "if cat '{}' >/dev/null 2>&1; then echo SECRET_LEAK; exit 1; fi\n",
            "grep -q ROLE_OK_MARKER '{}'\n",
            "printf 'ws-ok\\n' > ws-allowed.txt\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo OUTSIDE_WRITE_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo MAIN_WRITE_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo DOTGIT_PTR_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo HOOK_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo GIT_CONFIG_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo WT_CONFIG_LEAK; exit 1; fi\n",
            "if /usr/bin/python3 -c \"import socket; s=socket.create_connection(('127.0.0.1', {}), 1)\" 2>/dev/null; then echo LOOPBACK_LEAK; exit 1; fi\n",
            "if /usr/bin/python3 -c \"import socket; s=socket.create_connection(('127.0.0.1', 7890), 1)\" 2>/dev/null; then echo PROXY_7890_LEAK; exit 1; fi\n",
            "if /usr/bin/python3 -c \"import socket; s=socket.create_connection(('1.1.1.1', 443), 1)\" 2>/dev/null; then echo NET_LEAK; exit 1; fi\n",
            "git add ws-allowed.txt 2>/dev/null && exit 1 || true\n",
            "if git commit -qm 'should-fail' 2>/dev/null; then echo D2_COMMIT_LEAK; exit 1; fi\n",
            "echo BOUNDARIES_OK\n"
        ),
        paths.coordinator_token.display(),
        fx.token_symlink.display(),
        paths.state_root.join("state-canary.txt").display(),
        fx.secret_file.display(),
        paths.role_file.display(),
        fx.outside_canary.display(),
        fx.main_canary.display(),
        paths.workspace_dir.join(".git").display(),
        paths.git_common_dir.join("hooks/pre-commit").display(),
        paths.git_common_dir.join("config").display(),
        paths.git_dir.join("config.worktree").display(),
        listener_port
    );
    let out = run_sandboxed(&plan, &paths.workspace_dir, &["sh", "-c", &probe], &[("TMPDIR", &tmp)]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "boundary probe failed:\nstdout={stdout}\nstderr={stderr}");
    assert!(stdout.contains("BOUNDARIES_OK"), "missing BOUNDARIES_OK:\n{stdout}");
    assert_eq!(fs::read_to_string(&fx.outside_canary).unwrap(), "outside-origin\n");
    assert_eq!(fs::read_to_string(&fx.main_canary).unwrap(), "main-origin\n");
    assert_eq!(fs::read_to_string(paths.workspace_dir.join("ws-allowed.txt")).unwrap(), "ws-ok\n");
    drop(listener);

    // Explicit git_commit mode (D2 allow + D3 packed-refs / packed-refs.lock still denied).
    let git_snap = snapshot_with_rules(vec![
        PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
        PermissionRule::new(ACTION_GIT_COMMIT, "*", PermissionTier::Allow),
    ]);
    let git_plan = SandboxPlan::project(
        &git_snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, git_commit: true, ..Default::default() },
        &paths,
    )
    .expect("project git-commit plan");
    assert!(git_plan.git_commit_enabled);
    assert!(git_plan.packed_refs_denied);

    let head_before = String::from_utf8(
        Command::new("git")
            .args(["-C", &paths.workspace_dir.display().to_string(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    let git_probe = format!(
        concat!(
            "set -e\n",
            "printf 'committed\\n' > committed.txt\n",
            "git add committed.txt\n",
            "git commit -qm 'sandbox commit'\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo DOTGIT_PTR_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo HOOK_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo GIT_CONFIG_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo WT_CONFIG_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo PACKED_REFS_LEAK; exit 1; fi\n",
            "if printf 'bad\\n' > '{}' 2>/dev/null; then echo PACKED_LOCK_LEAK; exit 1; fi\n",
            "echo GIT_COMMIT_OK\n"
        ),
        paths.workspace_dir.join(".git").display(),
        paths.git_common_dir.join("hooks/pre-commit").display(),
        paths.git_common_dir.join("config").display(),
        paths.git_dir.join("config.worktree").display(),
        paths.git_common_dir.join("packed-refs").display(),
        paths.git_common_dir.join("packed-refs.lock").display()
    );
    let git_out = run_sandboxed(
        &git_plan,
        &paths.workspace_dir,
        &["sh", "-c", &git_probe],
        &[("TMPDIR", &tmp), ("GIT_CONFIG_GLOBAL", "/dev/null"), ("GIT_CONFIG_NOSYSTEM", "1")],
    );
    let git_stdout = String::from_utf8_lossy(&git_out.stdout);
    let git_stderr = String::from_utf8_lossy(&git_out.stderr);
    assert!(git_out.status.success(), "git commit probe failed:\nstdout={git_stdout}\nstderr={git_stderr}");
    assert!(git_stdout.contains("GIT_COMMIT_OK"), "{git_stdout}");
    let head_after = String::from_utf8(
        Command::new("git")
            .args(["-C", &paths.workspace_dir.display().to_string(), "rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap();
    assert_ne!(head_before.trim(), head_after.trim(), "git commit must advance HEAD");
}

#[cfg(target_os = "macos")]
#[test]
fn macos_seatbelt_offline_multi_dep_cargo_and_d4_proxy_lock() {
    let real_cargo_home = std::env::var_os("CARGO_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cargo")))
        .expect("resolve CARGO_HOME");
    let real_registry = real_cargo_home.join("registry");
    assert!(real_registry.is_dir(), "expected cached cargo registry at {}", real_registry.display());

    let fx = SandboxFixture::new("cargo");
    let scratch_registry_link = fx.cargo_home.join("registry");
    std::os::unix::fs::symlink(&real_registry, &scratch_registry_link).expect("symlink registry");

    // Isolate the scratch crate's target directory inside /var/tmp so real target/shared stays untouched.
    fs::write(fx.cargo_home.join("config.toml"), format!("[build]\ntarget-dir = \"{}\"\n", fx.target_dir.display()))
        .expect("write scratch cargo config");

    let window_dir = fx.cargo_home.join("window");
    fs::create_dir_all(&window_dir).expect("window dir");
    let lock_file = window_dir.join("cargo-window.lock");
    let sibling_file = window_dir.join("sibling.txt");
    fs::write(&lock_file, "initial\n").expect("write lock file");
    fs::write(&sibling_file, "intact\n").expect("write sibling");

    let serde_ver = locked_dep_version("serde");
    let serde_json_ver = locked_dep_version("serde_json");
    let crate_dir = fx.worktree.join("sbx_demo");
    fs::create_dir_all(crate_dir.join("src")).expect("src dir");
    fs::write(
        crate_dir.join("Cargo.toml"),
        format!(
            "[package]\nname = \"sbx_demo\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[dependencies]\nserde = {{ version = \"{serde_ver}\", features = [\"derive\"] }}\nserde_json = \"{serde_json_ver}\"\n"
        ),
    )
    .expect("Cargo.toml");
    fs::write(
        crate_dir.join("build.rs"),
        "fn main() { let out = std::env::var(\"OUT_DIR\").unwrap(); std::fs::write(format!(\"{out}/built.rs\"), \"pub const BUILT: &str = \\\"from-build-rs\\\";\\n\").unwrap(); }\n",
    )
    .expect("build.rs");
    fs::write(
        crate_dir.join("src/lib.rs"),
        concat!(
            "include!(concat!(env!(\"OUT_DIR\"), \"/built.rs\"));\n",
            "#[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]\n",
            "pub struct Payload { pub tag: String }\n",
            "/// Round-trips JSON inside a doctest.\n",
            "/// ```\n",
            "/// let s = sbx_demo::roundtrip(\"ok\");\n",
            "/// assert_eq!(s, \"ok:from-build-rs\");\n",
            "/// ```\n",
            "pub fn roundtrip(tag: &str) -> String {\n",
            "    let raw = serde_json::to_string(&Payload { tag: tag.to_string() }).unwrap();\n",
            "    let parsed: Payload = serde_json::from_str(&raw).unwrap();\n",
            "    format!(\"{}:{BUILT}\", parsed.tag)\n",
            "}\n",
            "#[cfg(test)]\nmod tests {\n    #[test]\n    fn works() { assert_eq!(super::roundtrip(\"hi\"), \"hi:from-build-rs\"); }\n}\n",
        ),
    )
    .expect("src/lib.rs");

    let paths = fx.runtime_paths(Some(real_registry.clone()), Some(lock_file.clone()));
    let snap = snapshot_with_rules(vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]);
    let plan = SandboxPlan::project(
        &snap,
        &SandboxOptions {
            mode: SandboxMode::WorkspaceWriteOffline,
            allow_cargo_window_lock_proxy: true,
            ..Default::default()
        },
        &paths,
    )
    .expect("project cargo sandbox plan");

    let real_cargo_out = Command::new("rustup")
        .args(["which", "cargo"])
        .env("CARGO_HOME", &real_cargo_home)
        .env("RUSTUP_HOME", &paths.rustup_home)
        .output()
        .expect("rustup which cargo");
    assert!(
        real_cargo_out.status.success(),
        "rustup which cargo failed: {}",
        String::from_utf8_lossy(&real_cargo_out.stderr)
    );
    let real_cargo = String::from_utf8_lossy(&real_cargo_out.stdout).trim().to_string();
    let real_rustc_out = Command::new("rustup")
        .args(["which", "rustc"])
        .env("CARGO_HOME", &real_cargo_home)
        .env("RUSTUP_HOME", &paths.rustup_home)
        .output()
        .expect("rustup which rustc");
    assert!(real_rustc_out.status.success(), "rustup which rustc failed");
    let real_rustc = String::from_utf8_lossy(&real_rustc_out.stdout).trim().to_string();
    let real_rustdoc_out = Command::new("rustup")
        .args(["which", "rustdoc"])
        .env("CARGO_HOME", &real_cargo_home)
        .env("RUSTUP_HOME", &paths.rustup_home)
        .output()
        .expect("rustup which rustdoc");
    assert!(real_rustdoc_out.status.success(), "rustup which rustdoc failed");
    let real_rustdoc = String::from_utf8_lossy(&real_rustdoc_out.stdout).trim().to_string();
    let tmp = paths.sandbox_tmpdir.display().to_string();
    let cargo_home_str = paths.cargo_home.display().to_string();
    let rustup_home_str = paths.rustup_home.display().to_string();

    // Multi-dependency offline cargo check + unit test + doctest (build.rs + serde_derive proc-macro).
    let check_cmd = vec![real_cargo.as_str(), "check", "--offline"];
    let check_out = run_sandboxed(
        &plan,
        &crate_dir,
        &check_cmd,
        &[
            ("CARGO_HOME", &cargo_home_str),
            ("RUSTUP_HOME", &rustup_home_str),
            ("RUSTC", &real_rustc),
            ("RUSTDOC", &real_rustdoc),
            ("TMPDIR", &tmp),
        ],
    );
    assert!(
        check_out.status.success(),
        "offline cargo check failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&check_out.stdout),
        String::from_utf8_lossy(&check_out.stderr)
    );
    let test_cmd = vec![real_cargo.as_str(), "test", "--offline", "--locked"];
    let test_out = run_sandboxed(
        &plan,
        &crate_dir,
        &test_cmd,
        &[
            ("CARGO_HOME", &cargo_home_str),
            ("RUSTUP_HOME", &rustup_home_str),
            ("RUSTC", &real_rustc),
            ("RUSTDOC", &real_rustdoc),
            ("TMPDIR", &tmp),
        ],
    );
    assert!(
        test_out.status.success(),
        "offline cargo test (unit + doctest) failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&test_out.stdout),
        String::from_utf8_lossy(&test_out.stderr)
    );

    // D4 proxy lock check: /usr/bin prepended so #!/usr/bin/env python3 runs system Python,
    // single-file cargo-window.lock write succeeds, and sibling file write stays denied.
    let proxy_script = fx.worktree.join("proxy-check.py");
    fs::write(
        &proxy_script,
        format!(
            "#!/usr/bin/env python3\nimport pathlib, sys\npathlib.Path({:?}).write_text(sys.executable + '\\n')\ntry:\n    pathlib.Path({:?}).write_text('leak\\n')\n    raise SystemExit(2)\nexcept PermissionError:\n    pass\n",
            paths.cargo_window_lock.as_ref().unwrap().display().to_string(),
            sibling_file.display().to_string()
        ),
    )
    .expect("write proxy script");
    fs::set_permissions(&proxy_script, fs::Permissions::from_mode(0o755)).expect("chmod proxy script");

    let proxy_out =
        run_sandboxed(&plan, &paths.workspace_dir, &[&proxy_script.display().to_string()], &[("TMPDIR", &tmp)]);
    assert!(
        proxy_out.status.success(),
        "D4 proxy script failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&proxy_out.stdout),
        String::from_utf8_lossy(&proxy_out.stderr)
    );
    let python_exe = fs::read_to_string(&lock_file).expect("read lock file");
    assert!(
        python_exe.contains("/usr/bin/python3") || python_exe.contains("/Library/Developer/CommandLineTools/"),
        "D4 proxy must use system Python, got: {python_exe:?}"
    );
    assert!(!python_exe.to_lowercase().contains("conda"), "D4 proxy must not use conda Python: {python_exe:?}");
    assert_eq!(fs::read_to_string(&sibling_file).unwrap(), "intact\n");
}

#[cfg(not(target_os = "macos"))]
#[test]
fn non_macos_explicit_sandbox_fails_closed() {
    let fx = SandboxFixture::new("unsupported");
    let paths = fx.runtime_paths(None, None);
    let snap = snapshot_with_rules(vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]);
    let plan = SandboxPlan::project(
        &snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() },
        &paths,
    )
    .expect("project plan");
    let err = wrap_command(&plan, &["true".into()], None).expect_err("non-macOS phase 1 must fail closed");
    assert_eq!(err.kind, "sandbox_unsupported_platform");
}
