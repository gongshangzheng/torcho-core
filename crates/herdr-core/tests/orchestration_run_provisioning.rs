use herdr_core::api::CoreInfo;
use herdr_core::config::HostProvisioningRoots;
const KIND_HELD: &str = "workspace_busy";
const KIND_NOT_LIVE: &str = "terminal_not_live";
use herdr_core::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use herdr_core::orchestration::core_store::CoreStore;
use herdr_core::orchestration::provisioning::{
    ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE, ENV_NPM_STORE_DIR, ENV_PNPM_HOME, KIND_FORBIDDEN_PRESENT, KIND_INVALID_PATH,
    KIND_LOCKFILE_DRIFT, KIND_PATH_ESCAPE, KIND_UNSUPPORTED_CONFIG, REPO_CONFIG_REL_PATH,
};
use herdr_core::orchestration::run::parking::{
    AuthorityWait, KIND_ARTIFACT_REFERENCED, KIND_DISCARD_AUTH_EXPIRED, KIND_DISCARD_AUTH_REQUIRED,
    KIND_DISCARD_AUTH_REVOKED, KIND_EVIDENCE_REFERENCED, KIND_RETENTION_POLICY_REQUIRED,
    authority_wait_reason_for_error, classify_authority_wait, park_for_authority, park_wait_reason,
};
use herdr_core::orchestration::run::provision::{
    ENV_TORCHO_RUN_ID, ENV_TORCHO_SHARED_ROOT, ProvisionContext, ProvisionParams, RunProvisionParams,
    inject_receipt_env, provision_run_with_assets,
};
use herdr_core::orchestration::run::{
    ClaimSnapshot, Evidence, LastExit, ReclaimPolicy, Report, Run, Survival, TaskRef,
};
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::orchestration::types::{CheckoutMode, WaitOwner, WaitReason};
use herdr_core::orchestration::workspace::{PreflightItem, Table as WorkspaceTable};
use herdr_core::paths::Paths;
use herdr_core::platform::fs_link;
use herdr_core::rpc::RpcError;
use herdr_core::runtime::Core;
use herdr_core::terminals::{NewTerminal, Registry};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("hc-run-prov-test-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    Scratch(dir)
}

fn git(cwd: &Path, args: &[&str]) {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
    assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

fn seed_repo(base: &Path, provisioning_toml: Option<&str>) -> (PathBuf, PathBuf, PathBuf) {
    let main = base.join("main");
    let root = base.join("worktrees");
    let state = base.join("state");
    std::fs::create_dir_all(main.join("crates/app/src")).expect("app src");
    std::fs::create_dir_all(main.join("crates/other/src")).expect("other src");
    std::fs::create_dir_all(&state).expect("state dir");
    git(&main, &["init", "-b", "main"]);
    git(&main, &["config", "user.email", "test@example.invalid"]);
    git(&main, &["config", "user.name", "Test"]);
    std::fs::write(main.join(".gitignore"), "results\ncheckpoints/\nnode_modules\n.torcho-deps/\n").expect("gitignore");
    std::fs::write(main.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/app\"]\n").expect("Cargo.toml");
    std::fs::write(main.join("package.json"), "{\"name\":\"demo\"}\n").expect("package.json");
    std::fs::write(main.join("pnpm-lock.yaml"), "lockfileVersion: '9.0'\n").expect("pnpm-lock.yaml");
    std::fs::write(main.join("crates/app/src/lib.rs"), "pub fn app() {}\n").expect("app lib");
    std::fs::write(main.join("crates/other/src/lib.rs"), "pub fn other() {}\n").expect("other lib");
    if let Some(toml) = provisioning_toml {
        let cfg_path = main.join(REPO_CONFIG_REL_PATH);
        std::fs::create_dir_all(cfg_path.parent().expect("parent")).expect(".torcho dir");
        std::fs::write(&cfg_path, toml).expect("write provisioning.toml");
    }
    git(&main, &["add", "."]);
    git(&main, &["commit", "-m", "initial"]);
    (main, root, state)
}

fn live_terminal(reg: &mut Registry, pid: u32) -> u32 {
    let id = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("create terminal");
    let term = reg.terminals.get_mut(&id).expect("terminal record");
    term.pid = Some(pid);
    term.program_started_ms = Some(1500);
    id
}

fn admitted_run(runs: &mut CoreStore, run_id: &str) {
    admitted_run_in(runs, run_id, NodeState::Pending);
}

fn admitted_run_in(runs: &mut CoreStore, run_id: &str, state: NodeState) {
    let node_uuid = format!("node-{run_id}");
    let agent_uuid = format!("agent-{run_id}");
    runs.insert_node(NodeRow {
        node_uuid: node_uuid.clone(),
        handle: format!("node-{run_id}"),
        node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
        title: "test node".into(),
        summary: "test node summary".into(),
        revision: 0,
        state,
        attempt: 1,
        queue_reservation: None,
        wait: if state == NodeState::Waiting {
            Some(herdr_core::orchestration::core_sm::NodeWaitInfo {
                wait_cause: WaitReason::NeedsAuthority,
                wait_detail: "test".into(),
                wait_owner: WaitOwner::Human("owner".into()),
                release_event: "signal_ready".into(),
                return_point: "test".into(),
                resume_state: herdr_core::orchestration::core_sm::ResumeState::Active,
                needs_you_id: None,
            })
        } else {
            None
        },
        park_cause: (state == NodeState::Waiting).then_some(herdr_core::orchestration::run::ParkCause::Other),
        code_writers: Default::default(),
        deterministic_receipt: None,
        decision_cursor: None,
    })
    .expect("insert node");
    runs.insert_agent(AgentRow {
        agent_uuid: agent_uuid.clone(),
        handle: format!("worker-{run_id}"),
        display_name: "worker".into(),
        revision: 0,
        state: AgentState::Ready,
        parent_agent_uuid: None,
        worktree_uuid: None,
        node_queue: Vec::new(),
        inbox: Vec::new(),
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::Visible,
        terminal_address: None,
        session: None,
    })
    .expect("insert agent");
    runs.put_run(Run {
        run_id: run_id.to_string(),
        node_uuid,
        agent_uuid,
        attempt: 1,
        revision: 0,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::openspec("torcho-worktree-provisioning", "prov.run-integration"),
        acceptance: Vec::new(),
        acceptance_record: None,
        retained_attempts: Vec::new(),
        settlement: None,
        machine: None,
        terminal: None,
        workspace_id: None,
        repo_id: None,
        claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Evidence::default(),
        verify: None,
        report: Report::default(),
        last_exit: LastExit::default(),
        stop_evidence: None,
        outcome: None,
        rounds: Vec::new(),
        chain: None,
        created_ms: 1000,
        updated_ms: 1000,
        history: Vec::new(),
    })
    .expect("insert admitted run");
}

fn scratch_core(base: &Path) -> Arc<Core> {
    let paths = Paths {
        socket: base.join("core.sock"),
        holder_socket: base.join("core.holder.sock"),
        state: base.join("core-state"),
        config: base.join("core-config/config.toml"),
        coordinator_token_path: base.join("core-config/coordinator.token"),
    };
    paths.create_dirs().expect("create scratch core dirs");
    Core::start(paths, CoreInfo { id: "prov-run-test".into(), name: "prov-run-test".into() })
        .expect("start scratch core")
}

#[tokio::test]
async fn parallel_runs_get_isolated_results_and_guard_env() {
    let s = scratch();
    let core = scratch_core(&s.0);
    let _state_lock = core.lock();
    let shared = s.0.join("shared");
    std::fs::create_dir_all(shared.join("datasets")).expect("datasets");
    std::fs::create_dir_all(shared.join("checkpoints/pretrained")).expect("pretrained");

    let cfg = r#"
version = 1

[[env]]
name = "TORCHO_DATASET_DIR"
root = "shared"
source = "datasets"

[[env]]
name = "TORCHO_RUN_OUTPUT_DIR"
root = "shared"
base = "run-outputs"

[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"
"#;
    let (main, root, state) = seed_repo(&s.0, Some(cfg));
    let exclude_file = main.join(".git/info/exclude");
    let exclude_before = std::fs::read(&exclude_file).expect("info/exclude");

    let _ = &state;
    let mut workspaces = WorkspaceTable::default();
    let mut runs = CoreStore::empty();
    workspaces.register_repository(&mut runs, &main, 1000).await.expect("register repo");
    admitted_run(&mut runs, "run-alpha");
    admitted_run(&mut runs, "run-beta");

    let mut reg = Registry::default();
    let term_a_id = live_terminal(&mut reg, 101);
    let term_b_id = live_terminal(&mut reg, 102);

    let host_roots = HostProvisioningRoots { shared_root: Some(shared.clone()), overrides: BTreeMap::new() };
    let params_a = RunProvisionParams {
        workspace: ProvisionParams { root: &root, checkout: &main, name: "alpha", branch: "topic/alpha", base: "main" },
        agent_uuid: "agent-alpha",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let outcome_a = {
        let term_a = reg.terminals.get_mut(&term_a_id).expect("term a");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params_a, "run-alpha", 1, term_a, 2000)
            .await
            .expect("provision run-alpha")
    };

    let params_b = RunProvisionParams {
        workspace: ProvisionParams { root: &root, checkout: &main, name: "beta", branch: "topic/beta", base: "main" },
        agent_uuid: "agent-beta",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &outcome_a.receipt.per_task_outputs,
        existing_holders: std::slice::from_ref(&outcome_a.holder),
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let outcome_b = {
        let term_b = reg.terminals.get_mut(&term_b_id).expect("term b");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params_b, "run-beta", 1, term_b, 2100)
            .await
            .expect("provision run-beta")
    };

    assert_eq!(runs.run_state(&outcome_a.run), NodeState::Ready);
    assert_eq!(runs.run_state(&outcome_b.run), NodeState::Ready);
    assert_ne!(outcome_a.workspace.workspace_id, outcome_b.workspace.workspace_id);
    assert_ne!(outcome_a.run.capability_digest, outcome_b.run.capability_digest);

    let wt_a = PathBuf::from(&outcome_a.workspace.path);
    let wt_b = PathBuf::from(&outcome_b.workspace.path);
    assert!(!wt_a.join(".worktree.json").exists());
    assert!(!wt_b.join(".worktree.json").exists());
    assert_eq!(std::fs::read(&exclude_file).expect("info/exclude after"), exclude_before);

    // Parallel per-task directories are isolated and independently writable
    std::fs::write(wt_a.join("results/out.txt"), "alpha").expect("write a");
    std::fs::write(wt_b.join("results/out.txt"), "beta").expect("write b");
    assert_eq!(std::fs::read_to_string(shared.join("results/run-alpha/out.txt")).unwrap(), "alpha");
    assert_eq!(std::fs::read_to_string(shared.join("results/run-beta/out.txt")).unwrap(), "beta");

    // Bound terminals receive isolated env and worktree-scoped guard env
    let env_a = &reg.terminals[&term_a_id].restart_env;
    let env_b = &reg.terminals[&term_b_id].restart_env;
    let canonical_shared = std::fs::canonicalize(&shared).expect("canonical shared");
    let canonical_datasets = std::fs::canonicalize(shared.join("datasets")).expect("canonical datasets");
    let canonical_wt_a = std::fs::canonicalize(&wt_a).expect("canonical wt_a");
    let canonical_wt_b = std::fs::canonicalize(&wt_b).expect("canonical wt_b");

    assert_eq!(env_a[ENV_TORCHO_RUN_ID], "run-alpha");
    assert_eq!(env_b[ENV_TORCHO_RUN_ID], "run-beta");
    assert_eq!(env_a[ENV_TORCHO_SHARED_ROOT], shared.to_string_lossy().as_ref());
    assert_eq!(env_b[ENV_TORCHO_SHARED_ROOT], shared.to_string_lossy().as_ref());
    assert_eq!(env_a["TORCHO_DATASET_DIR"], canonical_datasets.to_string_lossy().as_ref());
    assert_eq!(env_b["TORCHO_DATASET_DIR"], canonical_datasets.to_string_lossy().as_ref());
    assert_eq!(
        env_a["TORCHO_RUN_OUTPUT_DIR"],
        canonical_shared.join("run-outputs/run-alpha").to_string_lossy().as_ref()
    );
    assert_eq!(
        env_b["TORCHO_RUN_OUTPUT_DIR"],
        canonical_shared.join("run-outputs/run-beta").to_string_lossy().as_ref()
    );

    let deps_a = canonical_wt_a.join(".torcho-deps").to_string_lossy().into_owned();
    let deps_b = canonical_wt_b.join(".torcho-deps").to_string_lossy().into_owned();
    for key in [ENV_PNPM_HOME, ENV_NPM_STORE_DIR, ENV_NPM_CACHE] {
        assert!(env_a[key].starts_with(&deps_a), "{key} for alpha: {}", env_a[key]);
        assert!(env_b[key].starts_with(&deps_b), "{key} for beta: {}", env_b[key]);
        assert_ne!(env_a[key], env_b[key], "{key} must differ between parallel worktrees");
    }
    assert_eq!(env_a[ENV_NPM_PREFER_OFFLINE], "true");
    assert_eq!(env_b[ENV_NPM_PREFER_OFFLINE], "true");
}

#[tokio::test]
async fn sparse_checkout_with_write_domains_applies_at_dispatch_and_rejects_escape() {
    let s = scratch();
    let core = scratch_core(&s.0);
    let _state_lock = core.lock();
    let shared = s.0.join("shared");
    std::fs::create_dir_all(&shared).expect("shared");
    let cfg = r#"
version = 1

[checkout]
mode = "sparse"
read_only_paths = ["Cargo.toml"]
"#;
    let (main, root, state) = seed_repo(&s.0, Some(cfg));
    let _ = &state;
    let mut workspaces = WorkspaceTable::default();
    let mut runs = CoreStore::empty();
    workspaces.register_repository(&mut runs, &main, 1000).await.expect("register repo");
    admitted_run(&mut runs, "run-sparse-bad");
    admitted_run(&mut runs, "run-sparse-ok");

    let mut reg = Registry::default();
    let term_bad = live_terminal(&mut reg, 201);
    let term_ok = live_terminal(&mut reg, 202);
    let host_roots = HostProvisioningRoots { shared_root: Some(shared), overrides: BTreeMap::new() };

    let bad_domains = vec!["../outside".to_string()];
    let bad_params = RunProvisionParams {
        workspace: ProvisionParams {
            root: &root,
            checkout: &main,
            name: "sparse-bad",
            branch: "topic/sparse-bad",
            base: "main",
        },
        agent_uuid: "agent-bad",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &bad_domains,
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let err = {
        let term = reg.terminals.get_mut(&term_bad).expect("term bad");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &bad_params, "run-sparse-bad", 1, term, 2000)
            .await
            .expect_err("escape write domain must fail closed")
    };
    assert_eq!(err.kind, KIND_INVALID_PATH);
    assert!(workspaces.workspaces.is_empty(), "invalid sparse domain must not create workspace");
    assert!(reg.terminals[&term_bad].restart_env.is_empty());

    let ok_domains = vec!["crates/app".to_string()];
    let ok_params = RunProvisionParams {
        workspace: ProvisionParams {
            root: &root,
            checkout: &main,
            name: "sparse-ok",
            branch: "topic/sparse-ok",
            base: "main",
        },
        agent_uuid: "agent-ok",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &ok_domains,
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let outcome = {
        let term = reg.terminals.get_mut(&term_ok).expect("term ok");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &ok_params, "run-sparse-ok", 1, term, 2100)
            .await
            .expect("sparse dispatch succeeds")
    };
    let wt = PathBuf::from(&outcome.workspace.path);
    assert_eq!(outcome.receipt.checkout_mode, CheckoutMode::Sparse);
    assert!(wt.join("Cargo.toml").exists());
    assert!(wt.join("crates/app/src/lib.rs").exists());
    assert!(!wt.join("crates/other/src/lib.rs").exists());
    assert_eq!(reg.terminals[&term_ok].restart_env[ENV_NPM_PREFER_OFFLINE], "true");
}

#[tokio::test]
async fn bidirectional_exclusivity_rejects_second_agent_and_second_worktree() {
    let s = scratch();
    let core = scratch_core(&s.0);
    let _state_lock = core.lock();
    let shared = s.0.join("shared");
    std::fs::create_dir_all(&shared).expect("shared");
    let cfg = r#"
version = 1

[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"
"#;
    let (main, root, state) = seed_repo(&s.0, Some(cfg));
    let _ = &state;
    let mut workspaces = WorkspaceTable::default();
    let mut runs = CoreStore::empty();
    workspaces.register_repository(&mut runs, &main, 1000).await.expect("register repo");
    admitted_run(&mut runs, "run-first");
    admitted_run(&mut runs, "run-second-agent");
    admitted_run(&mut runs, "run-second-wt");

    let mut reg = Registry::default();
    let term_1 = live_terminal(&mut reg, 301);
    let term_2 = live_terminal(&mut reg, 302);
    let term_3 = live_terminal(&mut reg, 303);
    let host_roots = HostProvisioningRoots { shared_root: Some(shared.clone()), overrides: BTreeMap::new() };

    let params_1 = RunProvisionParams {
        workspace: ProvisionParams {
            root: &root,
            checkout: &main,
            name: "shared-wt",
            branch: "topic/shared-wt",
            base: "main",
        },
        agent_uuid: "agent-one",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let outcome_1 = {
        let term = reg.terminals.get_mut(&term_1).expect("term 1");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params_1, "run-first", 1, term, 2000)
            .await
            .expect("first agent binds worktree")
    };

    // Second agent attempting to bind the already-Leased worktree is rejected
    let params_2 = RunProvisionParams {
        workspace: ProvisionParams {
            root: &root,
            checkout: &main,
            name: "shared-wt",
            branch: "topic/shared-wt",
            base: "main",
        },
        agent_uuid: "agent-two",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &outcome_1.receipt.per_task_outputs,
        existing_holders: std::slice::from_ref(&outcome_1.holder),
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let err_wt = {
        let term = reg.terminals.get_mut(&term_2).expect("term 2");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params_2, "run-second-agent", 1, term, 2100)
            .await
            .expect_err("second agent must be rejected on leased worktree")
    };
    assert_eq!(err_wt.kind, KIND_HELD);
    assert_eq!(runs.run_state(runs.get("run-second-agent", 1).expect("parked")), NodeState::Cancelled);
    assert!(reg.terminals[&term_2].restart_env.is_empty(), "rejected agent receives no env");
    assert!(!shared.join("results/run-second-agent").exists(), "rejected agent creates no per-task dir");

    // Same agent attempting to bind a second distinct worktree is also rejected
    let params_3 = RunProvisionParams {
        workspace: ProvisionParams {
            root: &root,
            checkout: &main,
            name: "other-wt",
            branch: "topic/other-wt",
            base: "main",
        },
        agent_uuid: "agent-one",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &outcome_1.receipt.per_task_outputs,
        existing_holders: std::slice::from_ref(&outcome_1.holder),
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let err_agent = {
        let term = reg.terminals.get_mut(&term_3).expect("term 3");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params_3, "run-second-wt", 1, term, 2200)
            .await
            .expect_err("same agent cannot hold two worktrees")
    };
    assert_eq!(err_agent.kind, KIND_HELD);
    assert!(reg.terminals[&term_3].restart_env.is_empty());

    // Direct env injection refuses mismatched agent without mutating terminal
    let env_err = inject_receipt_env(
        reg.terminals.get_mut(&term_2).expect("term 2"),
        &outcome_1.receipt,
        "agent-two",
        "run-second-agent",
        Some(&shared),
    )
    .expect_err("mismatched agent env injection refused");
    assert_eq!(env_err.kind, KIND_HELD);
    assert!(reg.terminals[&term_2].restart_env.is_empty());
}

#[tokio::test]
async fn privileged_conflicts_and_cleanup_refusals_park_with_needs_authority() {
    let s = scratch();
    let core = scratch_core(&s.0);
    let _state_lock = core.lock();
    let shared = s.0.join("shared");
    let outside = s.0.join("outside");
    std::fs::create_dir_all(shared.join("checkpoints/pretrained")).expect("pretrained");
    std::fs::create_dir_all(&outside).expect("outside");

    let cfg = r#"
version = 1

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"

[[paths]]
path = "secrets"
mode = "forbidden"
"#;
    let (main, root, state) = seed_repo(&s.0, Some(cfg));
    let _ = &state;
    let mut workspaces = WorkspaceTable::default();
    let mut runs = CoreStore::empty();
    workspaces.register_repository(&mut runs, &main, 1000).await.expect("register repo");
    admitted_run_in(&mut runs, "run-escape", NodeState::Active);

    let mut reg = Registry::default();
    let term_id = live_terminal(&mut reg, 401);
    let host_roots = HostProvisioningRoots { shared_root: Some(shared.clone()), overrides: BTreeMap::new() };

    // Pre-create worktree and plant an escaping symlink ancestor at checkpoints/
    let ws_params =
        ProvisionParams { root: &root, checkout: &main, name: "escape-wt", branch: "topic/escape-wt", base: "main" };
    let ws =
        herdr_core::orchestration::run::provision::provision_workspace(&mut workspaces, &mut runs, &ws_params, 1000)
            .await
            .expect("create ws");
    fs_link::create_dir_link(&outside, &Path::new(&ws.path).join("checkpoints")).expect("escape ancestor");

    let escape_params = RunProvisionParams {
        workspace: ws_params,
        agent_uuid: "agent-escape",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };
    let err = {
        let term = reg.terminals.get_mut(&term_id).expect("term");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &escape_params, "run-escape", 1, term, 2000)
            .await
            .expect_err("path escape must fail")
    };
    assert_eq!(err.kind, KIND_PATH_ESCAPE);

    let parked = runs.get("run-escape", 1).expect("parked run");
    assert_eq!(runs.run_state(parked), NodeState::Waiting);
    assert_eq!(park_wait_reason(&runs, parked), Some(WaitReason::NeedsAuthority));
    let wait = runs.run_wait(parked).expect("wait info");
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert!(wait.wait_detail.contains("waitReason=needs_authority"), "{}", wait.wait_detail);
    assert_eq!(wait.wait_owner, WaitOwner::Human("owner".into()));
    assert!(reg.terminals[&term_id].restart_env.is_empty());

    // Verify all privileged provisioning, preflight, and cleanup refusal kinds map to needs_authority
    for kind in [
        KIND_PATH_ESCAPE,
        KIND_FORBIDDEN_PRESENT,
        KIND_LOCKFILE_DRIFT,
        PreflightItem::KIND_UNDECLARED_IGNORED,
        PreflightItem::KIND_MANAGED_LINK_INVALID,
        PreflightItem::KIND_RECOVERY_REQUIRED,
        KIND_DISCARD_AUTH_REQUIRED,
        KIND_DISCARD_AUTH_EXPIRED,
        KIND_DISCARD_AUTH_REVOKED,
        KIND_RETENTION_POLICY_REQUIRED,
        KIND_EVIDENCE_REFERENCED,
        KIND_ARTIFACT_REFERENCED,
    ] {
        assert_eq!(authority_wait_reason_for_error(kind), Some(WaitReason::NeedsAuthority), "{kind}");
        let rpc_err = RpcError::new(kind, "denied", "request authority approval");
        let wait = classify_authority_wait("workspace cleanup", &rpc_err).expect("classified");
        let encoded = serde_json::to_value(&wait).expect("serialize AuthorityWait");
        assert_eq!(encoded.get("waitReason"), Some(&serde_json::json!("needs_authority")));
        let decoded: AuthorityWait = serde_json::from_value(encoded).expect("round-trip");
        assert_eq!(decoded, wait);
    }

    // Ordinary non-authority errors are rejected by park_for_authority without mutating state
    let mut ordinary_runs = CoreStore::empty();
    admitted_run(&mut ordinary_runs, "run-ordinary");
    for kind in [KIND_NOT_LIVE, KIND_HELD, "invalid_params", "git_failed"] {
        assert_eq!(authority_wait_reason_for_error(kind), None, "{kind}");
        let rpc_err = RpcError::new(kind, "operational", "retry");
        assert!(park_for_authority(&mut ordinary_runs, "run-ordinary", 1, "dispatch", &rpc_err, 3000).is_err());
        assert_eq!(ordinary_runs.run_state(ordinary_runs.get("run-ordinary", 1).unwrap()), NodeState::Pending);
    }
}

#[tokio::test]
async fn non_live_terminal_legacy_config_and_unknown_run_fail_closed() {
    let s = scratch();
    let core = scratch_core(&s.0);
    let _state_lock = core.lock();
    let shared = s.0.join("shared");
    std::fs::create_dir_all(&shared).expect("shared");
    let (main, root, state) = seed_repo(&s.0, None);
    let _ = &state;
    let mut workspaces = WorkspaceTable::default();
    let mut runs = CoreStore::empty();
    workspaces.register_repository(&mut runs, &main, 1000).await.expect("register repo");
    admitted_run(&mut runs, "run-dead-term");
    admitted_run(&mut runs, "run-legacy");

    let mut reg = Registry::default();
    let dead_id = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("dead terminal");
    let live_id = live_terminal(&mut reg, 501);
    let host_roots = HostProvisioningRoots { shared_root: Some(shared), overrides: BTreeMap::new() };

    let params = RunProvisionParams {
        workspace: ProvisionParams { root: &root, checkout: &main, name: "dead", branch: "topic/dead", base: "main" },
        agent_uuid: "agent-dead",
        host_roots: &host_roots,
        config: None,
        checkout_mode_override: None,
        write_domains: &[],
        existing_per_task_claims: &[],
        existing_holders: &[],
        sibling_worktrees: &[],
        supplied_digest: None,
    };

    // Unknown run returns not_found without creating a workspace
    let missing_err = {
        let term = reg.terminals.get_mut(&live_id).expect("live");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params, "run-missing", 1, term, 2000)
            .await
            .expect_err("unknown run refused")
    };
    assert_eq!(missing_err.kind, "not_found");
    assert!(workspaces.workspaces.is_empty());

    // Non-live terminal parks Blocked before creating workspace
    let dead_err = {
        let term = reg.terminals.get_mut(&dead_id).expect("dead");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params, "run-dead-term", 1, term, 2000)
            .await
            .expect_err("non-live terminal refused")
    };
    assert_eq!(dead_err.kind, KIND_NOT_LIVE);
    assert_eq!(runs.run_state(runs.get("run-dead-term", 1).unwrap()), NodeState::Cancelled);
    assert!(workspaces.workspaces.is_empty());

    // Legacy .worktree.json fails closed
    std::fs::write(main.join(".worktree.json"), "{}\n").expect("legacy file");
    let legacy_err = {
        let term = reg.terminals.get_mut(&live_id).expect("live");
        let mut ctx = ProvisionContext { workspaces: &mut workspaces };
        provision_run_with_assets(&mut runs, &mut ctx, &params, "run-legacy", 1, term, 2100)
            .await
            .expect_err("legacy config refused")
    };
    assert_eq!(legacy_err.kind, KIND_UNSUPPORTED_CONFIG);
    assert!(workspaces.workspaces.is_empty());
}
