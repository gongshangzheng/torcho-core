use herdr_core::config::{
    HostProvisioningRoots, KIND_PROVISIONING_OVERRIDE_UNCONFIGURED, KIND_SHARED_ROOT_UNCONFIGURED,
};
use herdr_core::orchestration::git::{self, current_branch, status_porcelain};
use herdr_core::orchestration::occupancy::AuthoritativeFacts;
use herdr_core::orchestration::provisioning::{
    CheckoutConfig, DepsConfig, DepsStrategy, ENV_NPM_CACHE, ENV_NPM_PREFER_OFFLINE, ENV_NPM_STORE_DIR, ENV_PNPM_HOME,
    KIND_ABSOLUTE_PATH_FORBIDDEN, KIND_COPY_CONFLICT, KIND_DEPS_WRITEBACK, KIND_FORBIDDEN_PRESENT, KIND_INVALID_PATH,
    KIND_INVALID_SOURCE, KIND_LOCKFILE_DRIFT, KIND_OVERLAPPING_PATHS, KIND_PATH_ESCAPE, KIND_PER_TASK_CONFLICT,
    KIND_PER_TASK_UNPROTECTED, KIND_UNSUPPORTED_CONFIG, NodeDepsConfig, PathMode, PathRule, ProvisionAction,
    ProvisionPlanRequest, ProvisionUndoStack, PythonDepsConfig, REPO_CONFIG_REL_PATH, RepoProvisioningConfig,
    UndoEntry, WARNING_SHARED_LINK_NOT_OS_READONLY, apply_checkout, apply_provision, load_repo_config,
    load_repo_config_file, parse_repo_config, plan_checkout, plan_provision, validate_partition_key,
};
use herdr_core::orchestration::types::{CheckoutMode, ManagedLinkMode, WorkspaceRecord, WorktreeHolderKey};
use herdr_core::orchestration::workspace::{
    KIND_MISSING_CHECKS, KIND_SPACE_MISMATCH, MANDATORY_ITEMS, PreflightItem, PreflightReport, check_space,
};
use herdr_core::platform::fs_link::{self, EntryKind};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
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
    let dir = std::env::temp_dir().join(format!("hc-prov-engine-test-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    Scratch(dir)
}

fn git(cwd: &Path, args: &[&str]) {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
    assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

fn seed_repo(base: &Path) -> PathBuf {
    let main = base.join("main");
    std::fs::create_dir_all(main.join("crates/app/src")).expect("app src");
    std::fs::create_dir_all(main.join("crates/other/src")).expect("other src");
    std::fs::create_dir_all(main.join("vendor/large-assets")).expect("vendor dir");
    std::fs::create_dir_all(main.join("testdata/blobs")).expect("testdata dir");
    git(&main, &["init", "-b", "main"]);
    git(&main, &["config", "user.email", "test@example.invalid"]);
    git(&main, &["config", "user.name", "Test"]);
    std::fs::write(
        main.join(".gitignore"),
        "ignored_runs/\ncheckpoints/\nresults\n.env.local\nnode_modules\n.venv\n.torcho-deps/\n",
    )
    .expect("gitignore");
    std::fs::write(main.join("Cargo.toml"), "[workspace]\nmembers = [\"crates/app\"]\n").expect("Cargo.toml");
    std::fs::write(main.join("Cargo.lock"), "version = 3\n").expect("Cargo.lock");
    std::fs::write(main.join("package.json"), "{\"name\":\"demo\"}\n").expect("package.json");
    std::fs::write(main.join("pnpm-lock.yaml"), "lockfileVersion: '9.0'\n").expect("pnpm-lock.yaml");
    std::fs::write(main.join("pyproject.toml"), "[project]\nname = \"demo\"\n").expect("pyproject.toml");
    std::fs::write(main.join("uv.lock"), "version = 1\n").expect("uv.lock");
    std::fs::write(main.join("crates/app/src/lib.rs"), "pub fn app() {}\n").expect("app lib");
    std::fs::write(main.join("crates/other/src/lib.rs"), "pub fn other() {}\n").expect("other lib");
    std::fs::write(main.join("vendor/large-assets/blob.bin"), "blob\n").expect("blob");
    std::fs::write(main.join("testdata/blobs/sample.dat"), "sample\n").expect("sample");
    git(&main, &["add", "."]);
    git(&main, &["commit", "-m", "initial"]);
    main
}

async fn preflight_workspace(s: &Scratch, label: &str, branch: &str) -> (PathBuf, PathBuf, WorkspaceRecord) {
    let main = seed_repo(&s.0);
    let worktree = s.0.join(format!("wt-{label}"));
    let plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("checkout plan");
    apply_checkout(&main, &worktree, branch, Some("main"), &plan).await.expect("checkout");
    let common = git::common_dir(&main).await.expect("common dir");
    let record = WorkspaceRecord {
        workspace_id: format!("ws-{label}"),
        generation: 1,
        repo_id: "repo-main".into(),
        path: worktree.to_string_lossy().into_owned(),
        branch: branch.into(),
        created_ms: 1_000,
        common_dir: common.to_string_lossy().into_owned(),
        name: label.into(),
    };
    (main, worktree, record)
}

fn host_roots(shared: &Path) -> HostProvisioningRoots {
    HostProvisioningRoots { shared_root: Some(shared.to_path_buf()), overrides: BTreeMap::new() }
}

fn base_request(
    main_checkout: &Path,
    worktree_path: &Path,
    roots: HostProvisioningRoots,
    config: RepoProvisioningConfig,
) -> ProvisionPlanRequest {
    ProvisionPlanRequest {
        main_checkout: main_checkout.to_path_buf(),
        worktree_path: worktree_path.to_path_buf(),
        worktree_uuid: "wt-0123456789abcdef01234567".into(),
        generation: 1,
        partition_key: Some("run-alpha".into()),
        host_roots: roots,
        config,
        checkout_mode_override: None,
        write_domains: Vec::new(),
        sibling_worktrees: Vec::new(),
        existing_per_task_claims: Vec::new(),
        exclusive_holder: Some(WorktreeHolderKey {
            agent_uuid: "agent-1".into(),
            worktree_uuid: "wt-0123456789abcdef01234567".into(),
            generation: 1,
        }),
    }
}

#[test]
fn repo_config_parses_narrow_schema_and_rejects_unknown_absolute_legacy_and_overlaps() {
    let valid = r#"
version = 1

[checkout]
mode = "full"
exclude = ["testdata/blobs"]
read_only_paths = ["Cargo.toml", "Cargo.lock"]

[[env]]
name = "TORCHO_DATASET_DIR"
root = "shared"
source = "datasets/imagenet"

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"

[[paths]]
path = "checkpoints/runs"
mode = "per-task"
root = "shared"
base = "checkpoints/runs"

[[paths]]
path = ".env.local"
mode = "copy"
root = "main_checkout"
source = ".env.local"

[[paths]]
path = "secrets"
mode = "forbidden"

[deps.node]
strategy = "isolated"
lockfiles = ["package.json", "pnpm-lock.yaml"]
forbid_main_store_link_writeback = true
"#;
    let parsed = parse_repo_config(valid).expect("valid narrow config");
    assert_eq!(parsed.version, 1);
    assert_eq!(parsed.checkout.mode, CheckoutMode::Full);
    assert_eq!(parsed.paths.len(), 4);
    assert_eq!(parsed.paths[1].mode, PathMode::PerTask);

    for bad_unknown in [
        "version = 1\nmodelPools = []\n",
        "version = 1\nequipment = {}\n",
        "version = 1\nintegration = \"cmd\"\n",
        "version = 2\n",
        "version = 1\n[checkout]\nextra = true\n",
    ] {
        let err = parse_repo_config(bad_unknown).expect_err("unknown field or bad version must fail");
        assert_eq!(err.kind, KIND_UNSUPPORTED_CONFIG, "{bad_unknown}");
    }

    for abs_case in [
        "version = 1\n[[paths]]\npath = \"/etc/passwd\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \"data\"\nmode = \"shared\"\nroot = \"shared\"\nsource = \"/abs/data\"\n",
        "version = 1\n[[paths]]\npath = \"data\"\nmode = \"shared\"\nroot = \"shared\"\nsource = \"C:\\\\data\"\n",
        "version = 1\n[[paths]]\npath = \"data\"\nmode = \"shared\"\nroot = \"shared\"\nsource = \"c:/data\"\n",
        "version = 1\n[[paths]]\npath = \"data\"\nmode = \"shared\"\nroot = \"shared\"\nsource = \"\\\\\\\\server\\\\share\"\n",
        "version = 1\n[checkout]\nexclude = [\"/vendor/assets\"]\n",
    ] {
        let err = parse_repo_config(abs_case).expect_err("absolute path must fail");
        assert_eq!(err.kind, KIND_ABSOLUTE_PATH_FORBIDDEN, "{abs_case}");
    }

    for bad_path in [
        "version = 1\n[[paths]]\npath = \"data/*\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \"data/?\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \"data/[a]\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \"../escape\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \".git/hooks\"\nmode = \"forbidden\"\n",
        "version = 1\n[[paths]]\npath = \"sub/.GIT/config\"\nmode = \"forbidden\"\n",
    ] {
        let err = parse_repo_config(bad_path).expect_err("wildcard/dotdot/.git must fail");
        assert_eq!(err.kind, KIND_INVALID_PATH, "{bad_path}");
    }

    let overlapping = r#"
version = 1
[[paths]]
path = "checkpoints"
mode = "shared"
root = "shared"
source = "checkpoints"

[[paths]]
path = "checkpoints/runs"
mode = "per-task"
root = "shared"
base = "checkpoints/runs"
"#;
    assert_eq!(parse_repo_config(overlapping).expect_err("parent-child overlap").kind, KIND_OVERLAPPING_PATHS);

    let reserved_env = "version = 1\n[[env]]\nname = \"PNPM_HOME\"\nroot = \"shared\"\nsource = \"pnpm\"\n";
    assert_eq!(parse_repo_config(reserved_env).expect_err("reserved env var").kind, KIND_UNSUPPORTED_CONFIG);

    let s = scratch();
    for legacy in [".worktree.json", ".worktree-share.json", "pi-worktree.json"] {
        let repo = s.0.join(format!("repo-{legacy}"));
        std::fs::create_dir_all(&repo).expect("repo dir");
        let legacy_path = repo.join(legacy);
        std::fs::write(&legacy_path, "{}\n").expect("write legacy");
        assert_eq!(load_repo_config_file(&legacy_path).expect_err("legacy file").kind, KIND_UNSUPPORTED_CONFIG);
        assert_eq!(load_repo_config(&repo).expect_err("legacy in repo").kind, KIND_UNSUPPORTED_CONFIG);
    }

    let clean_repo = s.0.join("repo-valid");
    std::fs::create_dir_all(clean_repo.join(".torcho")).expect(".torcho dir");
    assert!(load_repo_config(&clean_repo).expect("missing config is None").is_none());
    std::fs::write(clean_repo.join(REPO_CONFIG_REL_PATH), valid).expect("write config");
    assert_eq!(load_repo_config(&clean_repo).expect("load config").expect("Some"), parsed);
}

#[tokio::test]
async fn checkout_modes_full_exclude_sparse_and_unprovable_rule_rejection() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let gitignore_before = std::fs::read_to_string(main.join(".gitignore")).expect("gitignore");

    // 1. Default full checkout
    let wt_full = s.0.join("wt-full");
    let full_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("full plan");
    assert_eq!(full_plan.mode, CheckoutMode::Full);
    assert!(!full_plan.uses_sparse_checkout);
    assert!(full_plan.sparse_rules.is_empty());
    apply_checkout(&main, &wt_full, "topic/full", Some("main"), &full_plan).await.expect("apply full");
    assert!(wt_full.join("Cargo.toml").exists());
    assert!(wt_full.join("vendor/large-assets/blob.bin").exists());
    assert!(wt_full.join("testdata/blobs/sample.dat").exists());

    // 2. Full checkout with repo exclude list
    let wt_exclude = s.0.join("wt-exclude");
    let exclude_cfg = CheckoutConfig {
        mode: CheckoutMode::Full,
        exclude: vec!["vendor/large-assets".into(), "testdata/blobs".into()],
        read_only_paths: Vec::new(),
    };
    let exclude_plan = plan_checkout(&exclude_cfg, None, &[]).expect("exclude plan");
    assert_eq!(exclude_plan.mode, CheckoutMode::Full);
    assert!(exclude_plan.uses_sparse_checkout);
    apply_checkout(&main, &wt_exclude, "topic/exclude", Some("main"), &exclude_plan).await.expect("apply exclude");
    assert!(wt_exclude.join("Cargo.toml").exists());
    assert!(wt_exclude.join("crates/app/src/lib.rs").exists());
    assert!(!wt_exclude.join("vendor/large-assets/blob.bin").exists());
    assert!(!wt_exclude.join("testdata/blobs/sample.dat").exists());
    assert_eq!(current_branch(&wt_exclude).await.expect("branch"), "topic/exclude");
    assert!(status_porcelain(&wt_exclude).await.expect("status").trim().is_empty());
    assert!(main.join("vendor/large-assets/blob.bin").exists());
    assert_eq!(std::fs::read_to_string(main.join(".gitignore")).expect("gitignore unchanged"), gitignore_before);

    // 3. Explicit sparse mode with write domain + read_only_paths whitelist
    let wt_sparse = s.0.join("wt-sparse");
    let sparse_cfg = CheckoutConfig {
        mode: CheckoutMode::Sparse,
        exclude: Vec::new(),
        read_only_paths: vec!["Cargo.toml".into(), "Cargo.lock".into()],
    };
    let sparse_plan = plan_checkout(&sparse_cfg, None, &["crates/app".into()]).expect("sparse plan");
    assert_eq!(sparse_plan.mode, CheckoutMode::Sparse);
    assert!(sparse_plan.uses_sparse_checkout);
    apply_checkout(&main, &wt_sparse, "topic/sparse", Some("main"), &sparse_plan).await.expect("apply sparse");
    assert!(wt_sparse.join("Cargo.toml").exists());
    assert!(wt_sparse.join("Cargo.lock").exists());
    assert!(wt_sparse.join("crates/app/src/lib.rs").exists());
    assert!(!wt_sparse.join("crates/other/src/lib.rs").exists());
    assert!(!wt_sparse.join("vendor/large-assets/blob.bin").exists());
    assert!(status_porcelain(&wt_sparse).await.expect("status").trim().is_empty());

    // 4. Unprovable sparse rules fail closed before any worktree creation
    for bad_domain in ["/abs/path", "../outside", ".git/config", "!crates/app", "**", "*.rs", "crates/[a]"] {
        let err = plan_checkout(&sparse_cfg, None, &[bad_domain.into()]).expect_err("unprovable sparse rule");
        assert_eq!(err.kind, KIND_INVALID_PATH, "{bad_domain}");
    }
    let empty_sparse = CheckoutConfig { mode: CheckoutMode::Sparse, ..Default::default() };
    assert_eq!(plan_checkout(&empty_sparse, None, &[]).expect_err("empty sparse").kind, KIND_INVALID_PATH);
    let bad_exclude =
        CheckoutConfig { mode: CheckoutMode::Full, exclude: vec!["../escape".into()], ..Default::default() };
    assert_eq!(plan_checkout(&bad_exclude, None, &[]).expect_err("bad exclude").kind, KIND_INVALID_PATH);
}

#[tokio::test]
async fn env_bindings_host_override_shared_links_copy_excl_and_forbidden_assertions() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let shared = s.0.join("shared-root");
    let nvme = s.0.join("nvme-override");
    std::fs::create_dir_all(shared.join("datasets/imagenet")).expect("dataset dir");
    std::fs::create_dir_all(shared.join("checkpoints/pretrained")).expect("pretrained dir");
    std::fs::write(shared.join("checkpoints/pretrained/model.bin"), "weights").expect("weights");
    std::fs::create_dir_all(nvme.join("fast-cache")).expect("nvme cache");
    std::fs::write(main.join(".env.local"), "API_KEY=secret\n").expect("env local");

    let wt = s.0.join("wt-assets");
    let checkout_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("plan");
    apply_checkout(&main, &wt, "topic/assets", Some("main"), &checkout_plan).await.expect("checkout");

    let config = parse_repo_config(
        r#"
version = 1

[[env]]
name = "TORCHO_DATASET_DIR"
root = "shared"
source = "datasets/imagenet"

[[env]]
name = "TORCHO_NVME_CACHE"
root = "datasets_nvme"
source = "fast-cache"

[[env]]
name = "TORCHO_OUTPUT_DIR"
root = "shared"
base = "env-outputs"

[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"

[[paths]]
path = "checkpoints/runs"
mode = "per-task"
root = "shared"
base = "checkpoints/runs"

[[paths]]
path = ".env.local"
mode = "copy"
root = "main_checkout"
source = ".env.local"

[[paths]]
path = "secrets"
mode = "forbidden"
"#,
    )
    .expect("parse");

    // Missing shared_root fails closed
    let missing_shared = base_request(&main, &wt, HostProvisioningRoots::default(), config.clone());
    assert_eq!(
        plan_provision(&missing_shared).await.expect_err("shared root missing").kind,
        KIND_SHARED_ROOT_UNCONFIGURED
    );

    // Missing host override fails closed
    let missing_override = base_request(&main, &wt, host_roots(&shared), config.clone());
    assert_eq!(
        plan_provision(&missing_override).await.expect_err("override missing").kind,
        KIND_PROVISIONING_OVERRIDE_UNCONFIGURED
    );

    // Full host roots succeed; plan_provision itself makes zero disk mutations
    let mut roots = host_roots(&shared);
    roots.overrides.insert("datasets_nvme".into(), nvme.clone());
    let req = base_request(&main, &wt, roots.clone(), config.clone());
    let plan = plan_provision(&req).await.expect("plan provision");

    assert!(!wt.join("checkpoints").exists(), "plan_provision must be purely read-only");
    assert!(!wt.join(".env.local").exists(), "plan_provision must be purely read-only");
    assert!(!shared.join("checkpoints/runs/run-alpha").exists(), "plan_provision must not create per-task dirs");
    assert!(
        plan.warnings.iter().any(|w| w.starts_with(WARNING_SHARED_LINK_NOT_OS_READONLY)),
        "writable shared link must emit non-readonly warning: {:?}",
        plan.warnings
    );

    let exclude_file = main.join(".git/info/exclude");
    let exclude_before = std::fs::read(&exclude_file).expect("read info/exclude");

    let receipt = apply_provision(&plan, 1_735_000_000_000).expect("apply provision");

    // Zero worktree root metadata files and info/exclude untouched
    assert!(!wt.join(".worktree.json").exists());
    assert_eq!(std::fs::read(&exclude_file).expect("info/exclude after"), exclude_before);

    // Env bindings resolved without creating symlinks in worktree
    assert!(!wt.join("datasets").exists());
    assert_eq!(
        receipt.env.get("TORCHO_DATASET_DIR").map(String::as_str),
        Some(std::fs::canonicalize(shared.join("datasets/imagenet")).unwrap().to_string_lossy().as_ref())
    );
    assert_eq!(
        receipt.env.get("TORCHO_NVME_CACHE").map(String::as_str),
        Some(std::fs::canonicalize(nvme.join("fast-cache")).unwrap().to_string_lossy().as_ref())
    );
    assert!(shared.join("env-outputs/run-alpha").is_dir());
    assert_eq!(receipt.env.get(ENV_NPM_PREFER_OFFLINE).map(String::as_str), Some("true"));
    assert!(receipt.env.contains_key(ENV_PNPM_HOME));
    assert!(receipt.env.contains_key(ENV_NPM_STORE_DIR));
    assert!(receipt.env.contains_key(ENV_NPM_CACHE));

    // Mixed parent directory split: checkpoints is a real dir, children are separate links
    assert!(fs_link::inspect_link(&wt.join("checkpoints")).unwrap().is_real_dir());
    assert!(fs_link::inspect_link(&wt.join("checkpoints/pretrained")).unwrap().is_link());
    assert!(fs_link::inspect_link(&wt.join("checkpoints/runs")).unwrap().is_link());
    assert_eq!(std::fs::read_to_string(wt.join("checkpoints/pretrained/model.bin")).unwrap(), "weights");
    assert_eq!(std::fs::read_to_string(wt.join(".env.local")).unwrap(), "API_KEY=secret\n");
    assert_eq!(receipt.managed_links.len(), 2);
    assert_eq!(receipt.per_task_outputs.len(), 2);
    assert_eq!(receipt.copied_files, vec![".env.local".to_string()]);

    // Re-planning with same claims and identical copied file is idempotent (zero new actions)
    let mut idempotent_req = req.clone();
    idempotent_req.existing_per_task_claims = receipt.per_task_outputs.clone();
    let second_plan = plan_provision(&idempotent_req).await.expect("idempotent re-plan");
    assert!(second_plan.actions.is_empty(), "expected zero new actions, got {:?}", second_plan.actions);

    // Copy byte drift triggers copy_conflict without overwriting existing file
    std::fs::write(wt.join(".env.local"), "API_KEY=modified\n").expect("drift copy");
    let conflict = plan_provision(&idempotent_req).await.expect_err("copy conflict");
    assert_eq!(conflict.kind, KIND_COPY_CONFLICT);
    assert_eq!(std::fs::read_to_string(wt.join(".env.local")).unwrap(), "API_KEY=modified\n");

    // Forbidden path existing triggers forbidden_path_present
    std::fs::write(wt.join(".env.local"), "API_KEY=secret\n").expect("restore copy");
    std::fs::write(wt.join("secrets"), "oops\n").expect("create forbidden");
    assert_eq!(plan_provision(&idempotent_req).await.expect_err("forbidden present").kind, KIND_FORBIDDEN_PRESENT);
    std::fs::remove_file(wt.join("secrets")).expect("cleanup forbidden");

    // Copy mode rejects directory or symlink source
    let dir_copy_cfg = RepoProvisioningConfig {
        paths: vec![PathRule {
            path: "copied-dir".into(),
            mode: PathMode::Copy,
            root: Some("shared".into()),
            source: Some("datasets/imagenet".into()),
            base: None,
        }],
        ..Default::default()
    };
    let dir_copy_req = base_request(&main, &wt, roots, dir_copy_cfg);
    assert_eq!(plan_provision(&dir_copy_req).await.expect_err("dir copy refused").kind, KIND_INVALID_SOURCE);
}

#[tokio::test]
async fn parallel_per_task_isolation_conflicts_and_main_checkout_ignore_guards() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let shared = s.0.join("shared");
    std::fs::create_dir_all(&shared).expect("shared");

    let wt_a = s.0.join("wt-a");
    let wt_b = s.0.join("wt-b");
    let wt_c = s.0.join("wt-c");
    let checkout_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("plan");
    apply_checkout(&main, &wt_a, "topic/a", Some("main"), &checkout_plan).await.expect("wt-a");
    apply_checkout(&main, &wt_b, "topic/b", Some("main"), &checkout_plan).await.expect("wt-b");
    apply_checkout(&main, &wt_c, "topic/c", Some("main"), &checkout_plan).await.expect("wt-c");

    let cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"
"#,
    )
    .expect("parse");

    // Invalid partition keys rejected
    for bad_key in ["", "-leading-dash", ".dot", "..", "a/b", "a/../b", "bad space"] {
        assert_eq!(validate_partition_key(bad_key).expect_err("bad partition key").kind, KIND_INVALID_PATH);
    }

    // Parallel run-a and run-b receive disjoint directories
    let mut req_a = base_request(&main, &wt_a, host_roots(&shared), cfg.clone());
    req_a.worktree_uuid = "wt-a".into();
    req_a.partition_key = Some("run-a".into());
    let plan_a = plan_provision(&req_a).await.expect("plan a");
    let receipt_a = apply_provision(&plan_a, 100).expect("apply a");

    let mut req_b = base_request(&main, &wt_b, host_roots(&shared), cfg.clone());
    req_b.worktree_uuid = "wt-b".into();
    req_b.partition_key = Some("run-b".into());
    let plan_b = plan_provision(&req_b).await.expect("plan b");
    let _receipt_b = apply_provision(&plan_b, 200).expect("apply b");

    std::fs::write(wt_a.join("results/out.txt"), "from-a").expect("write a");
    std::fs::write(wt_b.join("results/out.txt"), "from-b").expect("write b");
    assert_eq!(std::fs::read_to_string(shared.join("results/run-a/out.txt")).unwrap(), "from-a");
    assert_eq!(std::fs::read_to_string(shared.join("results/run-b/out.txt")).unwrap(), "from-b");

    // Another worktree attempting to claim existing results/run-a is refused
    let mut req_c = base_request(&main, &wt_c, host_roots(&shared), cfg);
    req_c.worktree_uuid = "wt-c".into();
    req_c.partition_key = Some("run-a".into());
    req_c.existing_per_task_claims = receipt_a.per_task_outputs.clone();
    assert_eq!(plan_provision(&req_c).await.expect_err("unclaimed conflict").kind, KIND_PER_TASK_CONFLICT);
    assert_eq!(std::fs::read_to_string(shared.join("results/run-a/out.txt")).unwrap(), "from-a");

    // Main-checkout per-task base: unignored directory is refused
    let unignored_cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "results"
mode = "per-task"
root = "main_checkout"
base = "unignored_runs"
"#,
    )
    .expect("parse");
    let mut unignored_req = base_request(&main, &wt_c, host_roots(&shared), unignored_cfg);
    unignored_req.partition_key = Some("run-c".into());
    assert_eq!(plan_provision(&unignored_req).await.expect_err("unignored base").kind, KIND_PER_TASK_UNPROTECTED);

    // Main-checkout per-task base: tracked directory is refused
    let tracked_cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "results"
mode = "per-task"
root = "main_checkout"
base = "testdata/blobs"
"#,
    )
    .expect("parse");
    let mut tracked_req = base_request(&main, &wt_c, host_roots(&shared), tracked_cfg);
    tracked_req.partition_key = Some("run-c".into());
    assert_eq!(plan_provision(&tracked_req).await.expect_err("tracked base").kind, KIND_PER_TASK_UNPROTECTED);

    // Main-checkout per-task base: untracked + git-ignored succeeds
    let ignored_cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "results"
mode = "per-task"
root = "main_checkout"
base = "ignored_runs"
"#,
    )
    .expect("parse");
    let mut ignored_req = base_request(&main, &wt_c, host_roots(&shared), ignored_cfg);
    ignored_req.partition_key = Some("run-c".into());
    let ignored_plan = plan_provision(&ignored_req).await.expect("ignored main base passes");
    apply_provision(&ignored_plan, 300).expect("apply ignored main base");
    assert!(main.join("ignored_runs/run-c").is_dir());

    // Per-task base overlapping a shared source is refused
    let overlap_shared_cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "pretrained"
mode = "shared"
root = "shared"
source = "models/base"

[[paths]]
path = "runs"
mode = "per-task"
root = "shared"
base = "models"
"#,
    )
    .expect("parse");
    let overlap_req = base_request(&main, &wt_c, host_roots(&shared), overlap_shared_cfg);
    assert_eq!(plan_provision(&overlap_req).await.expect_err("per-task overlaps shared").kind, KIND_OVERLAPPING_PATHS);
}

#[tokio::test]
async fn ancestor_symlink_escape_is_blocked_before_any_write() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let shared = s.0.join("shared");
    let outside = s.0.join("outside-target");
    std::fs::create_dir_all(shared.join("checkpoints/pretrained")).expect("pretrained");
    std::fs::create_dir_all(&outside).expect("outside");

    let wt = s.0.join("wt-escape");
    let checkout_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("plan");
    apply_checkout(&main, &wt, "topic/escape", Some("main"), &checkout_plan).await.expect("checkout");

    // Place a symlink ancestor inside worktree pointing outside the worktree boundary
    fs_link::create_dir_link(&outside, &wt.join("checkpoints")).expect("create escape ancestor");

    let cfg = parse_repo_config(
        r#"
version = 1
[[paths]]
path = "checkpoints/pretrained"
mode = "shared"
root = "shared"
source = "checkpoints/pretrained"
"#,
    )
    .expect("parse");

    let req = base_request(&main, &wt, host_roots(&shared), cfg);
    let err = plan_provision(&req).await.expect_err("ancestor escape must fail");
    assert_eq!(err.kind, KIND_PATH_ESCAPE);
    assert!(!outside.join("pretrained").exists(), "no write may cross the symlink boundary");
}

#[tokio::test]
async fn mid_apply_failure_rolls_back_only_newly_created_entries_lifo() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let shared = s.0.join("shared");
    std::fs::create_dir_all(shared.join("datasets/a")).expect("dataset a");
    std::fs::write(shared.join("datasets/a/keep.txt"), "precious-shared-data").expect("shared data");
    std::fs::create_dir_all(shared.join("existing-d")).expect("existing d");
    std::fs::write(shared.join("existing-d/d.txt"), "d-data").expect("d data");
    std::fs::write(main.join(".env.local"), "TOKEN=abc\n").expect("env local");

    let wt = s.0.join("wt-rollback");
    let checkout_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("plan");
    apply_checkout(&main, &wt, "topic/rollback", Some("main"), &checkout_plan).await.expect("checkout");

    // Pre-existing satisfied link D before this provisioning run
    fs_link::create_dir_link(&shared.join("existing-d"), &wt.join("preexisting_d")).expect("link D");

    let cfg = parse_repo_config(
        r#"
version = 1

[[paths]]
path = "preexisting_d"
mode = "shared"
root = "shared"
source = "existing-d"

[[paths]]
path = "nested/link_a"
mode = "shared"
root = "shared"
source = "datasets/a"

[[paths]]
path = ".env.local"
mode = "copy"
root = "main_checkout"
source = ".env.local"

[[paths]]
path = "results"
mode = "per-task"
root = "shared"
base = "results"
"#,
    )
    .expect("parse");

    let req = base_request(&main, &wt, host_roots(&shared), cfg);
    let plan = plan_provision(&req).await.expect("plan before race");

    // Verify order: Link A, Copy B, CreatePerTaskDir C, Link C (D is already satisfied, not in actions)
    assert!(
        matches!(plan.actions.first(), Some(ProvisionAction::CreateLink { worktree_rel_path, .. }) if worktree_rel_path == "nested/link_a")
    );
    assert!(
        matches!(plan.actions.get(1), Some(ProvisionAction::CopyFile { worktree_rel_path, .. }) if worktree_rel_path == ".env.local")
    );
    assert!(matches!(plan.actions.get(2), Some(ProvisionAction::CreatePerTaskDir { .. })));

    // Simulate concurrent race creating results/run-alpha right before apply hits step C
    let race_dir = shared.join("results/run-alpha");
    std::fs::create_dir_all(&race_dir).expect("race create dir");
    std::fs::write(race_dir.join("other-run.txt"), "do-not-delete").expect("race marker");

    let err = apply_provision(&plan, 500).expect_err("step C conflict must trigger rollback");
    assert_eq!(err.kind, KIND_PER_TASK_CONFLICT);

    // Newly created B (.env.local) and A (nested/link_a + empty parent nested/) are rolled back
    assert_eq!(fs_link::inspect_link(&wt.join(".env.local")).unwrap().kind, EntryKind::Missing);
    assert_eq!(fs_link::inspect_link(&wt.join("nested/link_a")).unwrap().kind, EntryKind::Missing);
    assert_eq!(fs_link::inspect_link(&wt.join("nested")).unwrap().kind, EntryKind::Missing);

    // Pre-existing satisfied D, shared source contents, and racing dir remain completely intact
    assert!(fs_link::inspect_link(&wt.join("preexisting_d")).unwrap().is_link());
    assert_eq!(std::fs::read_to_string(shared.join("datasets/a/keep.txt")).unwrap(), "precious-shared-data");
    assert_eq!(std::fs::read_to_string(race_dir.join("other-run.txt")).unwrap(), "do-not-delete");

    // Direct ProvisionUndoStack LIFO safety verification
    let tmp_target = s.0.join("undo-target");
    let tmp_link = s.0.join("undo-link");
    let tmp_file = s.0.join("undo-file");
    let tmp_per_task = s.0.join("undo-per-task");
    std::fs::create_dir_all(&tmp_target).expect("target");
    std::fs::write(tmp_target.join("precious.txt"), "safe").expect("precious");
    fs_link::create_dir_link(&tmp_target, &tmp_link).expect("create link");
    std::fs::write(&tmp_file, "copy").expect("create file");
    std::fs::create_dir(&tmp_per_task).expect("create per-task dir");

    let mut stack = ProvisionUndoStack::new();
    stack.push(UndoEntry::CreatedPerTaskDir(tmp_per_task.clone()));
    stack.push(UndoEntry::CreatedLink(tmp_link.clone()));
    stack.push(UndoEntry::CopiedFile(tmp_file.clone()));
    assert_eq!(stack.len(), 3);
    assert!(stack.rollback().is_empty());
    assert!(stack.is_empty());
    assert!(!tmp_file.exists());
    assert_eq!(fs_link::inspect_link(&tmp_link).unwrap().kind, EntryKind::Missing);
    assert!(!tmp_per_task.exists());
    assert_eq!(std::fs::read_to_string(tmp_target.join("precious.txt")).unwrap(), "safe");
}

#[tokio::test]
async fn shared_deps_lockfile_drift_isolated_writeback_and_python_editable_boundary() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let shared = s.0.join("shared");
    std::fs::create_dir_all(&shared).expect("shared");
    std::fs::create_dir_all(main.join("node_modules/demo")).expect("node_modules");
    std::fs::write(main.join("node_modules/demo/index.js"), "module.exports = 1;\n").expect("index.js");

    let wt = s.0.join("wt-deps");
    let checkout_plan = plan_checkout(&CheckoutConfig::default(), None, &[]).expect("plan");
    apply_checkout(&main, &wt, "topic/deps", Some("main"), &checkout_plan).await.expect("checkout");

    // 1. Node shared strategy succeeds when lockfiles match byte-for-byte
    let node_shared_cfg = RepoProvisioningConfig {
        deps: DepsConfig {
            node: Some(NodeDepsConfig {
                strategy: DepsStrategy::Shared,
                path: "node_modules".into(),
                lockfiles: vec!["package.json".into(), "pnpm-lock.yaml".into()],
                forbid_main_store_link_writeback: true,
            }),
            python: None,
        },
        ..Default::default()
    };
    let req = base_request(&main, &wt, host_roots(&shared), node_shared_cfg.clone());
    let plan = plan_provision(&req).await.expect("matching lockfiles pass");
    let receipt = apply_provision(&plan, 600).expect("apply shared node_modules");
    assert!(fs_link::inspect_link(&wt.join("node_modules")).unwrap().is_link());
    assert_eq!(receipt.managed_links[0].mode, ManagedLinkMode::Shared);
    let expected_prefix = std::fs::canonicalize(&wt).unwrap().join(".torcho-deps").to_string_lossy().into_owned();
    assert!(receipt.env[ENV_PNPM_HOME].starts_with(&expected_prefix));
    assert!(receipt.env[ENV_NPM_STORE_DIR].starts_with(&expected_prefix));
    assert!(receipt.env[ENV_NPM_CACHE].starts_with(&expected_prefix));
    assert_eq!(receipt.env[ENV_NPM_PREFER_OFFLINE], "true");

    // 2. Isolated strategy rejects existing link pointing into main checkout
    let node_iso_cfg = RepoProvisioningConfig {
        deps: DepsConfig {
            node: Some(NodeDepsConfig {
                strategy: DepsStrategy::Isolated,
                path: "node_modules".into(),
                lockfiles: vec!["package.json".into(), "pnpm-lock.yaml".into()],
                forbid_main_store_link_writeback: true,
            }),
            python: None,
        },
        ..Default::default()
    };
    let iso_req = base_request(&main, &wt, host_roots(&shared), node_iso_cfg);
    assert_eq!(plan_provision(&iso_req).await.expect_err("writeback link blocked").kind, KIND_DEPS_WRITEBACK);

    // Clean link, then drift pnpm-lock.yaml by 1 byte -> lockfile_drift blocks shared link
    fs_link::remove_link_only(&wt.join("node_modules")).expect("remove node_modules link");
    std::fs::write(wt.join("pnpm-lock.yaml"), "lockfileVersion: '9.1'\n").expect("single-byte drift");
    assert_eq!(plan_provision(&req).await.expect_err("lockfile drift must block").kind, KIND_LOCKFILE_DRIFT);
    assert_eq!(fs_link::inspect_link(&wt.join("node_modules")).unwrap().kind, EntryKind::Missing);

    // 3. Python shared venv checks pyvenv.cfg and editable install boundary
    let venv = main.join(".venv");
    let site_packages = venv.join("lib/python3.12/site-packages");
    std::fs::create_dir_all(&site_packages).expect("site-packages");
    let py_cfg = RepoProvisioningConfig {
        deps: DepsConfig {
            node: None,
            python: Some(PythonDepsConfig {
                strategy: DepsStrategy::Shared,
                path: ".venv".into(),
                lockfiles: vec!["pyproject.toml".into(), "uv.lock".into()],
                check_editable_boundary: true,
            }),
        },
        ..Default::default()
    };
    let py_req = base_request(&main, &wt, host_roots(&shared), py_cfg);

    // Missing pyvenv.cfg / conda-meta fails closed
    assert_eq!(plan_provision(&py_req).await.expect_err("missing pyvenv.cfg").kind, KIND_LOCKFILE_DRIFT);

    // Add pyvenv.cfg + editable .pth pointing into main_checkout -> blocked
    std::fs::write(venv.join("pyvenv.cfg"), "home = /usr/bin\n").expect("pyvenv.cfg");
    let canonical_main = std::fs::canonicalize(&main).unwrap();
    let pth_file = site_packages.join("__editable__.demo.pth");
    std::fs::write(&pth_file, format!("{}\n", canonical_main.display())).expect("editable pth");
    assert_eq!(
        plan_provision(&py_req).await.expect_err("editable pointing into main blocked").kind,
        KIND_LOCKFILE_DRIFT
    );

    // Remove .pth, add direct_url.json editable pointing into main_checkout -> blocked
    std::fs::remove_file(&pth_file).expect("remove pth");
    let dist_info = site_packages.join("demo-0.1.0.dist-info");
    std::fs::create_dir_all(&dist_info).expect("dist-info");
    let direct_url = dist_info.join("direct_url.json");
    let file_url = format!("file://{}", canonical_main.to_string_lossy().replace('\\', "/"));
    std::fs::write(&direct_url, format!("{{\"url\":\"{file_url}\",\"dir_info\":{{\"editable\":true}}}}"))
        .expect("direct_url.json");
    assert_eq!(
        plan_provision(&py_req).await.expect_err("direct_url editable pointing into main blocked").kind,
        KIND_LOCKFILE_DRIFT
    );

    // Clean editable pointing to main -> Python shared venv passes and links cleanly
    std::fs::remove_file(&direct_url).expect("remove direct_url");
    let py_plan = plan_provision(&py_req).await.expect("clean python venv passes");
    let py_receipt = apply_provision(&py_plan, 700).expect("apply python venv");
    assert!(fs_link::inspect_link(&wt.join(".venv")).unwrap().is_link());
    assert_eq!(py_receipt.managed_links[0].worktree_rel_path, ".venv");
}

#[tokio::test]
async fn preflight_clean_real_workspace_passes_six_mandatory_gates() {
    let s = scratch();
    let (_main, worktree, record) = preflight_workspace(&s, "clean", "topic/clean").await;
    let barrier = s.0.join(".recovery-barrier.json");
    let report = PreflightReport::evaluate(
        &record,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert_eq!(report.items.iter().map(|item| item.name).collect::<Vec<_>>(), MANDATORY_ITEMS.to_vec());
    assert!(report.passed(), "clean workspace must pass: {:?}", report.first_blocked());
    assert!(report.refusal().is_none());
    let barrier_item = report.item("barrier").expect("barrier item");
    assert!(!barrier_item.blocked);
    assert!(barrier_item.fact.contains(".recovery-barrier.json"), "{}", barrier_item.fact);
    assert!(!worktree.join(".worktree.json").exists());
    assert!(status_porcelain(&worktree).await.expect("status").trim().is_empty());
}

#[test]
fn preflight_empty_and_partial_reports_refuse_with_missing_preflight_checks() {
    let empty = PreflightReport {
        workspace_id: "ws-empty".into(),
        items: Vec::new(),
        preserved: Vec::new(),
        advisory_diagnostics: Vec::new(),
    };
    assert!(!empty.passed());
    let refusal = empty.refusal().expect("empty report refuses");
    assert_eq!(refusal.kind, KIND_MISSING_CHECKS);
    assert!(refusal.message.contains("ws-empty"), "{}", refusal.message);
    for name in MANDATORY_ITEMS {
        assert!(refusal.message.contains(name), "missing {name}: {}", refusal.message);
    }

    let partial = PreflightReport {
        workspace_id: "ws-partial".into(),
        items: vec![PreflightItem {
            name: "uncommitted",
            kind: PreflightItem::KIND_WORKSPACE_DIRTY,
            hint: String::new(),
            blocked: false,
            fact: "clean".into(),
        }],
        preserved: Vec::new(),
        advisory_diagnostics: Vec::new(),
    };
    assert!(!partial.passed());
    let refusal = partial.refusal().expect("partial report refuses");
    assert_eq!(refusal.kind, KIND_MISSING_CHECKS);
    assert!(refusal.message.contains("ws-partial"), "{}", refusal.message);
    assert!(refusal.message.contains("ignored"), "{}", refusal.message);
}

#[tokio::test]
async fn preflight_barrier_refuses_before_probes_and_fails_closed_when_unreadable() {
    let s = scratch();
    let (_main, worktree, record) = preflight_workspace(&s, "barrier", "topic/barrier").await;
    std::fs::write(worktree.join(".git"), "gitdir: /nonexistent/torcho-missing-gitdir\n").expect("corrupt git");
    std::fs::write(worktree.join("Cargo.toml"), "dirty\n").expect("dirty worktree");
    let barrier = s.0.join(".recovery-barrier.json");
    std::fs::write(&barrier, "{}").expect("write barrier");

    let err = PreflightReport::evaluate(
        &record,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("barrier refuses preflight");
    assert_eq!(err.kind, PreflightItem::KIND_RECOVERY_REQUIRED);
    assert!(err.message.contains(".recovery-barrier.json"), "{}", err.message);

    let unreadable = s.0.join("barrier-dir").join("\0barrier");
    let err = PreflightReport::evaluate(
        &record,
        None,
        &AuthoritativeFacts::default(),
        &unreadable,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("unreadable barrier state refuses preflight");
    assert_eq!(err.kind, PreflightItem::KIND_RECOVERY_REQUIRED);
    assert!(err.message.contains("cannot establish"), "{}", err.message);
}

#[tokio::test]
async fn preflight_unreadable_git_status_blocks_uncommitted_with_observed_error() {
    let s = scratch();
    let (_main, worktree, record) = preflight_workspace(&s, "status", "topic/status").await;
    std::fs::write(worktree.join(".git"), "gitdir: /nonexistent/torcho-missing-gitdir\n").expect("corrupt git");

    let report = PreflightReport::evaluate(
        &record,
        None,
        &AuthoritativeFacts::default(),
        &s.0.join(".recovery-barrier.json"),
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight returns report");
    assert!(!report.passed());
    let uncommitted = report.item("uncommitted").expect("uncommitted item");
    assert!(uncommitted.blocked);
    assert_eq!(uncommitted.kind, git::KIND_GIT);
    assert!(uncommitted.fact.contains("git status --porcelain"), "{}", uncommitted.fact);
    let refusal = report.refusal().expect("blocked preflight refuses");
    assert_eq!(refusal.kind, git::KIND_GIT);
}

#[tokio::test]
async fn preflight_unknown_authoritative_resources_block_occupancy_and_git_lock() {
    let s = scratch();
    let (_main, _worktree, record) = preflight_workspace(&s, "unknown", "topic/unknown").await;
    let barrier = s.0.join(".recovery-barrier.json");

    let unreadable =
        AuthoritativeFacts { unreadable: Some("authority store not observable".into()), ..Default::default() };
    let report = PreflightReport::evaluate(&record, None, &unreadable, &barrier, "main", &[std::process::id()])
        .await
        .expect("preflight runs");
    let occupancy = report.item("occupancy").expect("occupancy item");
    assert!(occupancy.blocked);
    assert!(occupancy.fact.contains("authority store not observable"), "{}", occupancy.fact);
    assert!(!report.passed());

    let holder = WorktreeHolderKey {
        agent_uuid: "agent-unknown".into(),
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation,
    };
    let bound = AuthoritativeFacts { agent_bindings: vec![holder.clone()], ..Default::default() };
    let report = PreflightReport::evaluate(&record, None, &bound, &barrier, "main", &[std::process::id()])
        .await
        .expect("preflight runs");
    let occupancy = report.item("occupancy").expect("occupancy item");
    assert!(occupancy.blocked);
    assert_eq!(occupancy.kind, PreflightItem::KIND_WORKSPACE_OCCUPIED);
    assert!(occupancy.fact.contains("agent-unknown"), "{}", occupancy.fact);

    let lock_facts = AuthoritativeFacts { git_lock_holders: vec![holder], ..Default::default() };
    let report = PreflightReport::evaluate(&record, None, &lock_facts, &barrier, "main", &[std::process::id()])
        .await
        .expect("preflight runs");
    let lock = report.item("git lock").expect("git lock item");
    assert!(lock.blocked);
    assert_eq!(lock.kind, PreflightItem::KIND_WORKSPACE_LOCKED);
    assert!(lock.fact.contains("agent-unknown"), "{}", lock.fact);
}

#[tokio::test]
async fn preflight_ignored_blocker_names_the_path_while_other_items_report() {
    let s = scratch();
    let (_main, worktree, record) = preflight_workspace(&s, "ignored", "topic/ignored").await;
    std::fs::create_dir_all(worktree.join("ignored_runs")).expect("ignored dir");
    std::fs::write(worktree.join("ignored_runs/rogue.log"), "rogue\n").expect("ignored file");

    let report = PreflightReport::evaluate(
        &record,
        None,
        &AuthoritativeFacts::default(),
        &s.0.join(".recovery-barrier.json"),
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(!report.passed());
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_UNDECLARED_IGNORED);
    assert!(ignored.fact.contains("ignored_runs/rogue.log"), "{}", ignored.fact);
    assert!(!report.item("uncommitted").expect("uncommitted item").blocked);
    assert!(!report.item("barrier").expect("barrier item").blocked);
    assert_eq!(report.refusal().expect("refusal").kind, PreflightItem::KIND_UNDECLARED_IGNORED);
}

#[test]
fn preflight_check_space_rejects_foreign_caller_and_run_credential_machine() {
    check_space(None, None).expect("local preflight stays in its space");
    let caller = check_space(Some("remote-caller"), None).expect_err("foreign caller rejected");
    assert_eq!(caller.kind, KIND_SPACE_MISMATCH);
    assert!(caller.message.contains("remote-caller"), "{}", caller.message);
    let credential = check_space(None, Some("remote-run")).expect_err("foreign run credential rejected");
    assert_eq!(credential.kind, KIND_SPACE_MISMATCH);
    assert!(credential.message.contains("remote-run"), "{}", credential.message);
}
