use herdr_core::orchestration::git::{
    self, KIND_GIT, checkout_head, sparse_checkout_init_non_cone, sparse_checkout_set, worktree_add_no_checkout,
};
use herdr_core::orchestration::leases::{Table as LeaseTable, TerminalFacts, TerminalState};
use herdr_core::orchestration::occupancy::{
    AdvisoryProbe, AdvisoryScan, AuthoritativeFacts, RetentionIntent, interpret_lsof_output,
};
use herdr_core::orchestration::types::{
    CheckoutMode, LeaseMode, LeaseRecord, ManagedLinkKind, ManagedLinkMode, ManagedLinkRecord, PreservedLink,
    ProvisioningReceipt, Verification, WorkspaceRecord, WorktreeHolderKey,
};
use herdr_core::orchestration::workspace::{
    KIND_MISMATCH, PreflightItem, PreflightReport, Table as WorkspaceTable, create_workspace,
};
use herdr_core::platform::fs_link::{LinkKind, create_dir_link, default_dir_link_kind};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(label: &str) -> Scratch {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let base =
        std::env::var_os("HC_TEST_TMPDIR").map(PathBuf::from).filter(|p| p.is_dir()).unwrap_or_else(std::env::temp_dir);
    let dir = base.join(format!("hc-preflight-prov-{label}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    Scratch(dir)
}

fn git_cmd(cwd: &Path, args: &[&str]) {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
    assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

fn managed_link_kind(kind: LinkKind) -> ManagedLinkKind {
    match kind {
        LinkKind::Symlink => ManagedLinkKind::Symlink,
        LinkKind::Junction => ManagedLinkKind::Junction,
    }
}

fn seed_repo(base: &Path) -> (PathBuf, PathBuf) {
    let main = base.join("main");
    std::fs::create_dir_all(main.join("vendor/large-assets")).expect("vendor dir");
    git_cmd(&main, &["init", "-b", "main"]);
    git_cmd(&main, &["config", "user.email", "test@example.invalid"]);
    git_cmd(&main, &["config", "user.name", "Test"]);
    std::fs::write(
        main.join(".gitignore"),
        "datasets\nresults\ncheckpoints/\n.env.local\nignored_dir/\nrogue_link\n*.tmp\n",
    )
    .expect("write gitignore");
    std::fs::write(main.join("file.txt"), "one\n").expect("write file.txt");
    std::fs::write(main.join("other.txt"), "two\n").expect("write other.txt");
    std::fs::write(main.join("vendor/large-assets/blob.bin"), "blob\n").expect("write blob");
    git_cmd(&main, &["add", "."]);
    git_cmd(&main, &["commit", "-m", "initial"]);
    (main, base.join("worktrees"))
}

async fn setup_workspace(s: &Scratch) -> (PathBuf, WorkspaceRecord) {
    let (main, root) = seed_repo(&s.0);
    let mut table = WorkspaceTable::default();
    table.register_repository(&main, 1000).await.expect("register repo");
    let record = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 2000)
        .await
        .expect("create workspace")
        .record;
    (main, record)
}

fn base_receipt(record: &WorkspaceRecord) -> ProvisioningReceipt {
    ProvisioningReceipt {
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation,
        provisioned_ms: 2000,
        checkout_mode: CheckoutMode::Full,
        sparse_rules: Vec::new(),
        env: BTreeMap::new(),
        managed_links: Vec::new(),
        per_task_outputs: Vec::new(),
        copied_files: Vec::new(),
        warnings: Vec::new(),
        exclusive_holder: None,
    }
}

#[tokio::test]
async fn clean_workspace_with_declared_external_links_passes_and_lists_preserved() {
    let s = scratch("clean-preserved");
    let (_main, record) = setup_workspace(&s).await;
    let ws = Path::new(&record.path);

    let shared_datasets = s.0.join("shared/datasets");
    let shared_pretrained = s.0.join("shared/checkpoints/pretrained");
    let per_task_results = s.0.join("outputs/results/run-01");
    std::fs::create_dir_all(&shared_datasets).expect("datasets dir");
    std::fs::create_dir_all(&shared_pretrained).expect("pretrained dir");
    std::fs::create_dir_all(&per_task_results).expect("results dir");
    std::fs::write(shared_datasets.join("train.bin"), b"dataset-bytes").expect("dataset file");
    std::fs::write(shared_pretrained.join("model.pt"), b"weights-bytes").expect("weights file");
    std::fs::write(per_task_results.join("metrics.json"), b"{\"loss\":0.1}").expect("results file");

    std::fs::create_dir_all(ws.join("checkpoints")).expect("checkpoints parent");
    let datasets_kind =
        managed_link_kind(create_dir_link(&shared_datasets, &ws.join("datasets")).expect("datasets link"));
    let pretrained_kind = managed_link_kind(
        create_dir_link(&shared_pretrained, &ws.join("checkpoints/pretrained")).expect("pretrained link"),
    );
    let results_kind =
        managed_link_kind(create_dir_link(&per_task_results, &ws.join("results")).expect("results link"));
    std::fs::write(ws.join(".env.local"), "TOKEN=local\n").expect("copied file");

    let mut receipt = base_receipt(&record);
    receipt.managed_links = vec![
        ManagedLinkRecord {
            worktree_rel_path: "datasets".into(),
            target_path: shared_datasets.to_string_lossy().into_owned(),
            link_kind: datasets_kind,
            mode: ManagedLinkMode::Shared,
        },
        ManagedLinkRecord {
            worktree_rel_path: "checkpoints/pretrained".into(),
            target_path: shared_pretrained.to_string_lossy().into_owned(),
            link_kind: pretrained_kind,
            mode: ManagedLinkMode::Shared,
        },
        ManagedLinkRecord {
            worktree_rel_path: "results".into(),
            target_path: per_task_results.to_string_lossy().into_owned(),
            link_kind: results_kind,
            mode: ManagedLinkMode::PerTask,
        },
    ];
    receipt.copied_files = vec![".env.local".into()];

    let leases = LeaseTable::default();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &s.0.join(".recovery-barrier.json"),
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight succeeds");

    assert!(report.passed(), "expected clean pass, got blocked: {:?}", report.first_blocked());
    assert_eq!(report.items.len(), 6);
    assert_eq!(
        report.items.iter().map(|i| i.name).collect::<Vec<_>>(),
        vec!["uncommitted", "ignored", "unmerged", "git lock", "occupancy", "barrier"]
    );

    let expected_preserved = vec![
        PreservedLink {
            worktree_rel_path: "checkpoints/pretrained".into(),
            target_path: shared_pretrained.canonicalize().expect("canon pretrained").to_string_lossy().into_owned(),
            link_kind: pretrained_kind,
            mode: ManagedLinkMode::Shared,
        },
        PreservedLink {
            worktree_rel_path: "datasets".into(),
            target_path: shared_datasets.canonicalize().expect("canon datasets").to_string_lossy().into_owned(),
            link_kind: datasets_kind,
            mode: ManagedLinkMode::Shared,
        },
        PreservedLink {
            worktree_rel_path: "results".into(),
            target_path: per_task_results.canonicalize().expect("canon results").to_string_lossy().into_owned(),
            link_kind: results_kind,
            mode: ManagedLinkMode::PerTask,
        },
    ];
    assert_eq!(report.preserved, expected_preserved);
    assert!(!ws.join(".worktree.json").exists(), "preflight must never write .worktree.json");
    assert_eq!(std::fs::read(shared_datasets.join("train.bin")).expect("intact"), b"dataset-bytes");
    assert_eq!(std::fs::read(per_task_results.join("metrics.json")).expect("intact"), b"{\"loss\":0.1}");
}

#[tokio::test]
async fn undeclared_ignored_regular_file_directory_and_symlink_block_preflight() {
    let s = scratch("undeclared-ignored");
    let (_main, record) = setup_workspace(&s).await;
    let ws = Path::new(&record.path);
    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");

    // 1. Undeclared ignored regular file.
    std::fs::write(ws.join("scratch.tmp"), "temp\n").expect("write ignored tmp");
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(!report.passed());
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_UNDECLARED_IGNORED);
    assert!(ignored.fact.contains("scratch.tmp"), "{}", ignored.fact);
    assert_eq!(report.refusal().expect("refusal").kind, "undeclared_ignored_present");
    assert!(!report.item("uncommitted").expect("uncommitted").blocked);
    assert!(!report.item("unmerged").expect("unmerged").blocked);
    std::fs::remove_file(ws.join("scratch.tmp")).expect("clean scratch.tmp");

    // 2. Undeclared ignored real directory with nested file.
    std::fs::create_dir_all(ws.join("ignored_dir/sub")).expect("ignored dir");
    std::fs::write(ws.join("ignored_dir/sub/cache.bin"), "cache").expect("write ignored dir file");
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_UNDECLARED_IGNORED);
    assert!(ignored.fact.contains("ignored_dir/sub/cache.bin"), "{}", ignored.fact);
    std::fs::remove_dir_all(ws.join("ignored_dir")).expect("clean ignored_dir");

    // 3. Undeclared ignored external link must not bypass whitelist.
    let external = s.0.join("external-rogue");
    std::fs::create_dir_all(&external).expect("external dir");
    create_dir_link(&external, &ws.join("rogue_link")).expect("create rogue link");
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_UNDECLARED_IGNORED);
    assert!(ignored.fact.contains("rogue_link"), "{}", ignored.fact);
    assert!(report.preserved.is_empty());
    herdr_core::platform::fs_link::remove_link_only(&ws.join("rogue_link")).expect("remove rogue link");

    // 4. Declared managed link alongside an undeclared file in the same ignored parent directory.
    let shared_pretrained = s.0.join("shared/pretrained");
    std::fs::create_dir_all(&shared_pretrained).expect("pretrained dir");
    std::fs::create_dir_all(ws.join("checkpoints")).expect("checkpoints dir");
    let link_kind =
        managed_link_kind(create_dir_link(&shared_pretrained, &ws.join("checkpoints/pretrained")).expect("link"));
    std::fs::write(ws.join("checkpoints/stray.bin"), "stray").expect("stray file");
    let mut receipt = base_receipt(&record);
    receipt.managed_links.push(ManagedLinkRecord {
        worktree_rel_path: "checkpoints/pretrained".into(),
        target_path: shared_pretrained.to_string_lossy().into_owned(),
        link_kind,
        mode: ManagedLinkMode::Shared,
    });
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_UNDECLARED_IGNORED);
    assert!(ignored.fact.contains("checkpoints/stray.bin"), "{}", ignored.fact);
    assert_eq!(report.preserved.len(), 1);
    assert_eq!(report.preserved[0].worktree_rel_path, "checkpoints/pretrained");
}

#[tokio::test]
async fn invalid_managed_links_and_mismatched_receipt_block_preflight() {
    let s = scratch("invalid-links");
    let (_main, record) = setup_workspace(&s).await;
    let ws = Path::new(&record.path);
    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");
    let link_kind = managed_link_kind(default_dir_link_kind());

    // 1. Declared managed link pointing inside the worktree boundary.
    let inside_target = ws.join("vendor");
    create_dir_link(&inside_target, &ws.join("datasets")).expect("inside link");
    let mut receipt = base_receipt(&record);
    receipt.managed_links.push(ManagedLinkRecord {
        worktree_rel_path: "datasets".into(),
        target_path: inside_target.to_string_lossy().into_owned(),
        link_kind,
        mode: ManagedLinkMode::Shared,
    });
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    assert!(report.preserved.is_empty());
    herdr_core::platform::fs_link::remove_link_only(&ws.join("datasets")).expect("remove inside link");

    // 2. Declared managed link pointing to an ancestor enclosing the worktree.
    let enclosing = ws.parent().expect("worktree parent").to_path_buf();
    create_dir_link(&enclosing, &ws.join("datasets")).expect("enclosing link");
    receipt.managed_links[0].target_path = enclosing.to_string_lossy().into_owned();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    herdr_core::platform::fs_link::remove_link_only(&ws.join("datasets")).expect("remove enclosing link");

    // 3. Declared managed link pointing to a different external target than recorded in receipt.
    let declared_ext = s.0.join("ext-declared");
    let actual_ext = s.0.join("ext-actual");
    std::fs::create_dir_all(&declared_ext).expect("declared ext");
    std::fs::create_dir_all(&actual_ext).expect("actual ext");
    create_dir_link(&actual_ext, &ws.join("datasets")).expect("mismatched target link");
    receipt.managed_links[0].target_path = declared_ext.to_string_lossy().into_owned();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    assert!(ignored.fact.contains("does not match declared external target"), "{}", ignored.fact);
    herdr_core::platform::fs_link::remove_link_only(&ws.join("datasets")).expect("remove mismatched link");

    // 4. Dangling declared managed link.
    let ephemeral = s.0.join("ephemeral-ext");
    std::fs::create_dir_all(&ephemeral).expect("ephemeral");
    create_dir_link(&ephemeral, &ws.join("datasets")).expect("dangling link");
    std::fs::remove_dir(&ephemeral).expect("delete target to dangle");
    receipt.managed_links[0].target_path = ephemeral.to_string_lossy().into_owned();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    assert!(ignored.fact.contains("dangling"), "{}", ignored.fact);
    herdr_core::platform::fs_link::remove_link_only(&ws.join("datasets")).expect("remove dangling link");

    // 5. Declared managed link replaced on disk by an empty real directory.
    std::fs::create_dir_all(ws.join("datasets")).expect("real empty dir");
    receipt.managed_links[0].target_path = declared_ext.to_string_lossy().into_owned();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    std::fs::remove_dir(ws.join("datasets")).expect("remove empty dir");

    // 6. Symlink ancestor escape inside worktree.
    let outside_parent = s.0.join("outside-checkpoints");
    std::fs::create_dir_all(&outside_parent).expect("outside parent");
    create_dir_link(&declared_ext, &outside_parent.join("pretrained")).expect("nested external link");
    create_dir_link(&outside_parent, &ws.join("checkpoints")).expect("escaping parent symlink");
    let mut escape_receipt = base_receipt(&record);
    escape_receipt.managed_links.push(ManagedLinkRecord {
        worktree_rel_path: "checkpoints/pretrained".into(),
        target_path: declared_ext.to_string_lossy().into_owned(),
        link_kind,
        mode: ManagedLinkMode::Shared,
    });
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&escape_receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, PreflightItem::KIND_MANAGED_LINK_INVALID);
    herdr_core::platform::fs_link::remove_link_only(&ws.join("checkpoints")).expect("remove escaping parent");

    // 7. Receipt with mismatched generation fails closed.
    let mut stale_receipt = base_receipt(&record);
    stale_receipt.generation = record.generation + 1;
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&stale_receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, KIND_MISMATCH);
}

#[tokio::test]
async fn hidden_index_flags_block_uncommitted_even_when_porcelain_is_clean() {
    let s = scratch("hidden-flags");
    let (_main, record) = setup_workspace(&s).await;
    let ws = Path::new(&record.path);
    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");

    git_cmd(ws, &["update-index", "--skip-worktree", "file.txt"]);
    std::fs::write(ws.join("file.txt"), "hidden local change\n").expect("modify skip-worktree file");
    assert!(git::status_porcelain(ws).await.expect("porcelain").trim().is_empty());

    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(!report.passed());
    let uncommitted = report.item("uncommitted").expect("uncommitted");
    assert!(uncommitted.blocked);
    assert_eq!(uncommitted.kind, PreflightItem::KIND_WORKSPACE_DIRTY);
    assert!(uncommitted.fact.contains("file.txt"), "{}", uncommitted.fact);
    assert!(uncommitted.fact.contains("skip-worktree"), "{}", uncommitted.fact);

    git_cmd(ws, &["update-index", "--no-skip-worktree", "file.txt"]);
    git_cmd(ws, &["checkout", "--", "file.txt"]);

    git_cmd(ws, &["update-index", "--assume-unchanged", "other.txt"]);
    std::fs::write(ws.join("other.txt"), "hidden assume-unchanged change\n").expect("modify assume-unchanged file");
    assert!(git::status_porcelain(ws).await.expect("porcelain").trim().is_empty());

    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let uncommitted = report.item("uncommitted").expect("uncommitted");
    assert!(uncommitted.blocked);
    assert_eq!(uncommitted.kind, PreflightItem::KIND_WORKSPACE_DIRTY);
    assert!(uncommitted.fact.contains("other.txt"), "{}", uncommitted.fact);
    assert!(uncommitted.fact.contains("assume-unchanged"), "{}", uncommitted.fact);

    git_cmd(ws, &["update-index", "--no-assume-unchanged", "other.txt"]);
    git_cmd(ws, &["checkout", "--", "other.txt"]);
    let clean = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(clean.passed(), "clearing flags restores pass: {:?}", clean.first_blocked());
}

#[tokio::test]
async fn sparse_checkout_omissions_pass_while_manual_hidden_flags_still_block() {
    let s = scratch("sparse-hidden");
    let (main, root) = seed_repo(&s.0);
    let wt_path = root.join("main/main/sparse-wt");
    std::fs::create_dir_all(wt_path.parent().expect("parent")).expect("create parent");

    worktree_add_no_checkout(&main, &wt_path, "topic/sparse", Some("main")).await.expect("worktree add --no-checkout");
    sparse_checkout_init_non_cone(&wt_path).await.expect("sparse init");
    let rules = vec!["/*".to_string(), "!/vendor/large-assets/".to_string()];
    sparse_checkout_set(&wt_path, &rules).await.expect("sparse set");
    checkout_head(&wt_path).await.expect("checkout HEAD");

    let common = git::common_dir(&main).await.expect("common dir");
    let record = WorkspaceRecord {
        workspace_id: "0123456789abcdef01234567".into(),
        generation: 1,
        repo_id: "fedcba9876543210fedcba98".into(),
        path: wt_path.to_string_lossy().into_owned(),
        branch: "topic/sparse".into(),
        created_ms: 1000,
        common_dir: common.to_string_lossy().into_owned(),
        name: "sparse-wt".into(),
    };
    let mut receipt = base_receipt(&record);
    receipt.sparse_rules = rules;

    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");

    // Clean sparse worktree passes even though git sets skip-worktree on excluded absent paths.
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "clean sparse worktree must pass: {:?}", report.first_blocked());

    // Manually flagging an included materialized file with assume-unchanged still blocks.
    git_cmd(&wt_path, &["update-index", "--assume-unchanged", "file.txt"]);
    let blocked = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let uncommitted = blocked.item("uncommitted").expect("uncommitted");
    assert!(uncommitted.blocked);
    assert!(uncommitted.fact.contains("file.txt"), "{}", uncommitted.fact);
    assert!(uncommitted.fact.contains("assume-unchanged"), "{}", uncommitted.fact);
    git_cmd(&wt_path, &["update-index", "--no-assume-unchanged", "file.txt"]);

    // Manually creating a file on disk at an excluded skip-worktree path also blocks.
    std::fs::create_dir_all(wt_path.join("vendor/large-assets")).expect("recreate excluded dir");
    std::fs::write(wt_path.join("vendor/large-assets/blob.bin"), "injected\n").expect("write excluded file");
    let blocked = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let uncommitted = blocked.item("uncommitted").expect("uncommitted");
    assert!(uncommitted.blocked);
    assert!(uncommitted.fact.contains("vendor/large-assets/blob.bin"), "{}", uncommitted.fact);
}

#[tokio::test]
async fn failed_git_ignore_inspection_blocks_fail_closed() {
    let s = scratch("git-ignore-fail");
    let (_main, record) = setup_workspace(&s).await;
    // Corrupt `.git` worktree pointer so `git ls-files --others --ignored --exclude-standard -z` fails.
    std::fs::write(Path::new(&record.path).join(".git"), "gitdir: /nonexistent/torcho-missing-gitdir\n")
        .expect("corrupt .git");

    let leases = LeaseTable::default();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &s.0.join(".recovery-barrier.json"),
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight returns report");

    assert!(!report.passed());
    let ignored = report.item("ignored").expect("ignored item");
    assert!(ignored.blocked);
    assert_eq!(ignored.kind, KIND_GIT);
    assert!(ignored.fact.contains("ls-files"), "{}", ignored.fact);
}

#[tokio::test]
async fn authoritative_bindings_retention_leases_and_git_lock_holders_block_cross_platform() {
    let s = scratch("authoritative-occupancy");
    let (_main, record) = setup_workspace(&s).await;
    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");

    // 1. Active Agent binding in AuthoritativeFacts blocks occupancy naming the holder.
    let holder = WorktreeHolderKey {
        agent_uuid: "agent-alpha-01".into(),
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation,
    };
    let facts = AuthoritativeFacts { agent_bindings: vec![holder.clone()], ..Default::default() };
    let report = PreflightReport::evaluate(&record, &leases, None, &facts, &barrier, "main", &[std::process::id()])
        .await
        .expect("preflight runs");
    assert!(!report.passed());
    let occ = report.item("occupancy").expect("occupancy");
    assert!(occ.blocked);
    assert_eq!(occ.kind, PreflightItem::KIND_WORKSPACE_OCCUPIED);
    assert!(occ.fact.contains("agent-alpha-01"), "{}", occ.fact);
    assert!(occ.fact.contains(&record.workspace_id), "{}", occ.fact);
    assert!(occ.fact.contains("generation=1"), "{}", occ.fact);

    // 2. Exclusive holder recorded in ProvisioningReceipt also blocks occupancy.
    let mut receipt = base_receipt(&record);
    receipt.exclusive_holder = Some(holder.clone());
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        Some(&receipt),
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let occ = report.item("occupancy").expect("occupancy");
    assert!(occ.blocked);
    assert!(occ.fact.contains("agent-alpha-01"), "{}", occ.fact);

    // 3. Pending retention intent blocks occupancy naming (agent_uuid, worktree_uuid).
    let retention_facts = AuthoritativeFacts {
        retention_intents: vec![RetentionIntent {
            agent_uuid: "agent-retain-99".into(),
            worktree_uuid: record.workspace_id.clone(),
        }],
        ..Default::default()
    };
    let report =
        PreflightReport::evaluate(&record, &leases, None, &retention_facts, &barrier, "main", &[std::process::id()])
            .await
            .expect("preflight runs");
    let occ = report.item("occupancy").expect("occupancy");
    assert!(occ.blocked);
    assert_eq!(occ.kind, PreflightItem::KIND_WORKSPACE_OCCUPIED);
    assert!(occ.fact.contains("agent-retain-99"), "{}", occ.fact);
    assert!(occ.fact.contains(&record.workspace_id), "{}", occ.fact);

    // 4. Active write lease blocks with lease_held; stale write lease passes.
    let mut active_leases = LeaseTable::default();
    let held = LeaseRecord {
        lease_id: "0123456789abcdef01234569".into(),
        generation: 1,
        capability_digest: "aa".repeat(32),
        workspace_id: record.workspace_id.clone(),
        path: record.path.clone(),
        terminal: "t9".into(),
        pid: 9999,
        started_ms: 100,
        mode: LeaseMode::Write,
        created_ms: 1000,
        expires_ms: 901_000,
        verification: Verification::Active,
        blocked: None,
    };
    active_leases.leases.insert(held.lease_id.clone(), held.clone());
    let report = PreflightReport::evaluate(
        &record,
        &active_leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    let occ = report.item("occupancy").expect("occupancy");
    assert!(occ.blocked);
    assert_eq!(occ.kind, PreflightItem::KIND_LEASE_HELD);
    assert!(occ.fact.contains(&held.lease_id), "{}", occ.fact);
    assert!(occ.fact.contains("t9"), "{}", occ.fact);

    let finished = TerminalFacts {
        address: "t9".into(),
        state: TerminalState::Finished,
        pid: 9999,
        started_ms: 100,
        exit_code: Some(0),
        signal: None,
    };
    herdr_core::orchestration::leases::classify_on_finish(&mut active_leases, &finished, 2000);
    let report = PreflightReport::evaluate(
        &record,
        &active_leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "stale lease must not block: {:?}", report.first_blocked());

    // 5. Unreadable authoritative state fails closed.
    let unreadable_facts = AuthoritativeFacts { unreadable: Some("state db corrupt".into()), ..Default::default() };
    let report =
        PreflightReport::evaluate(&record, &leases, None, &unreadable_facts, &barrier, "main", &[std::process::id()])
            .await
            .expect("preflight runs");
    let occ = report.item("occupancy").expect("occupancy");
    assert!(occ.blocked);
    assert!(occ.fact.contains("state db corrupt"), "{}", occ.fact);

    // 6. Current and stale-generation authoritative Git lock holders block `git lock`.
    let stale_lock_holder = WorktreeHolderKey {
        agent_uuid: "agent-git-lock".into(),
        worktree_uuid: record.workspace_id.clone(),
        generation: record.generation + 5,
    };
    let lock_facts = AuthoritativeFacts { git_lock_holders: vec![stale_lock_holder], ..Default::default() };
    let report =
        PreflightReport::evaluate(&record, &leases, None, &lock_facts, &barrier, "main", &[std::process::id()])
            .await
            .expect("preflight runs");
    let lock_item = report.item("git lock").expect("git lock");
    assert!(lock_item.blocked);
    assert_eq!(lock_item.kind, PreflightItem::KIND_WORKSPACE_LOCKED);
    assert!(lock_item.fact.contains("agent-git-lock"), "{}", lock_item.fact);
    assert!(lock_item.fact.contains("stale"), "{}", lock_item.fact);
    assert!(!report.item("occupancy").expect("occupancy").blocked);

    // 7. Holdings for a different workspace do not block this workspace.
    let unrelated = AuthoritativeFacts {
        agent_bindings: vec![WorktreeHolderKey {
            agent_uuid: "agent-other".into(),
            worktree_uuid: "ffffffffffffffffffffffff".into(),
            generation: 1,
        }],
        git_lock_holders: vec![WorktreeHolderKey {
            agent_uuid: "agent-other".into(),
            worktree_uuid: "ffffffffffffffffffffffff".into(),
            generation: 1,
        }],
        retention_intents: vec![RetentionIntent {
            agent_uuid: "agent-other".into(),
            worktree_uuid: "ffffffffffffffffffffffff".into(),
        }],
        unreadable: None,
    };
    let report = PreflightReport::evaluate(&record, &leases, None, &unrelated, &barrier, "main", &[std::process::id()])
        .await
        .expect("preflight runs");
    assert!(report.passed(), "other workspace holdings must not block: {:?}", report.first_blocked());
}

#[tokio::test]
async fn advisory_scanner_warnings_unavailability_timeout_and_external_pids_never_hard_block() {
    let s = scratch("advisory-diagnostics");
    let (_main, record) = setup_workspace(&s).await;
    let ws = Path::new(&record.path);
    let leases = LeaseTable::default();
    let barrier = s.0.join(".recovery-barrier.json");

    // 1. Platform without external scanner permits clean removal and records advisory note.
    let unavailable = AdvisoryScan::Unavailable("no external process scanner on this platform".into());
    let report = PreflightReport::evaluate_with_advisory(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        AdvisoryProbe::Provided(unavailable),
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "scanner unavailability must never hard-block");
    assert_eq!(report.advisory_diagnostics.len(), 1);
    assert_eq!(report.advisory_diagnostics[0].code, "scanner_unavailable");

    // 2. Permission-limited lsof stderr warning is recorded as advisory without blocking.
    let lsof_warn = interpret_lsof_output(
        Some(0),
        "",
        "lsof: WARNING: can't stat() devfs file system /dev",
        ws,
        &[std::process::id()],
    );
    assert!(matches!(lsof_warn, AdvisoryScan::Warning(ref msg) if msg.contains("WARNING")));
    let report = PreflightReport::evaluate_with_advisory(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        AdvisoryProbe::Provided(lsof_warn),
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "lsof stderr warning must not hard-block");
    assert_eq!(report.advisory_diagnostics.len(), 1);
    assert_eq!(report.advisory_diagnostics[0].code, "scanner_warning");
    assert!(report.advisory_diagnostics[0].message.contains("WARNING"));

    // 3. Non-zero lsof exit also degrades to advisory warning.
    let lsof_exit_err = interpret_lsof_output(Some(1), "", "permission denied", ws, &[std::process::id()]);
    assert!(matches!(lsof_exit_err, AdvisoryScan::Warning(ref msg) if msg.contains("permission denied")));

    // 4. Real live scanner timeout degrades to advisory diagnostic without blocking.
    let report = PreflightReport::evaluate_with_advisory(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        AdvisoryProbe::LiveWithTimeout { exclude_pids: &[std::process::id()], timeout: Duration::ZERO },
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "scanner timeout must not hard-block");
    assert_eq!(report.advisory_diagnostics.len(), 1);
    assert!(
        report.advisory_diagnostics[0].code == "scanner_warning"
            || report.advisory_diagnostics[0].code == "scanner_unavailable"
    );

    // 5. Real external process with cwd in worktree does not hard-block when authoritative holdings are clear.
    #[cfg(unix)]
    {
        let mut sleeper = Command::new("sleep").arg("60").current_dir(ws).spawn().expect("spawn sleeper");
        let pid = sleeper.id();
        let report = PreflightReport::evaluate(
            &record,
            &leases,
            None,
            &AuthoritativeFacts::default(),
            &barrier,
            "main",
            &[std::process::id()],
        )
        .await
        .expect("preflight runs");
        sleeper.kill().expect("kill sleeper");
        let _ = sleeper.wait();

        assert!(report.passed(), "external process without authoritative holding must not hard-block");
        assert!(
            report
                .advisory_diagnostics
                .iter()
                .any(|d| d.code == "external_processes_observed" && d.message.contains(&pid.to_string())),
            "expected advisory pid diagnostic for {pid}, got {:?}",
            report.advisory_diagnostics
        );
    }

    // 6. Recovery barrier still refuses immediately.
    std::fs::write(&barrier, "{}").expect("plant barrier");
    let err = PreflightReport::evaluate(
        &record,
        &leases,
        None,
        &AuthoritativeFacts::default(),
        &barrier,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("barrier refuses");
    assert_eq!(err.kind, PreflightItem::KIND_RECOVERY_REQUIRED);
}
