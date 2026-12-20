use herdr_core::orchestration::git::{
    HiddenIndexEntry, HiddenIndexFlag, KIND_GIT, check_ignore, checkout_head, current_branch, ls_hidden_index_flags,
    ls_ignored_untracked, ls_tracked_under, run_git_with_timeout, sparse_checkout_init_non_cone, sparse_checkout_set,
    status_porcelain, worktree_add_no_checkout,
};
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

fn scratch() -> Scratch {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("hc-git-prov-test-{}-{id}", std::process::id()));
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
    std::fs::create_dir_all(main.join("src")).expect("src dir");
    std::fs::create_dir_all(main.join("vendor/large-assets")).expect("vendor dir");
    std::fs::create_dir_all(main.join("testdata/blobs")).expect("testdata dir");
    git(&main, &["init", "-b", "main"]);
    git(&main, &["config", "user.email", "test@example.invalid"]);
    git(&main, &["config", "user.name", "Test"]);
    std::fs::write(main.join(".gitignore"), "ignored/\nresults/\nshared_link\n*.tmp\n").expect("write gitignore");
    std::fs::write(main.join("Cargo.toml"), "[package]\nname = \"demo\"\n").expect("write Cargo.toml");
    std::fs::write(main.join("src/lib.rs"), "pub fn ok() {}\n").expect("write lib.rs");
    std::fs::write(main.join("src/中文 file.rs"), "pub fn zh() {}\n").expect("write utf8 tracked file");
    std::fs::write(main.join("vendor/large-assets/blob.bin"), "blob\n").expect("write blob");
    std::fs::write(main.join("testdata/blobs/sample.dat"), "sample\n").expect("write sample");
    git(&main, &["add", "."]);
    git(&main, &["commit", "-m", "initial"]);
    main
}

#[tokio::test]
async fn no_checkout_with_non_cone_exclude_omits_excluded_dirs_without_touching_main() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let wt = s.0.join("wt-exclude");
    let gitignore_before = std::fs::read_to_string(main.join(".gitignore")).expect("read main gitignore");

    worktree_add_no_checkout(&main, &wt, "topic/exclude", Some("main")).await.expect("worktree add --no-checkout");
    assert!(!wt.join("Cargo.toml").exists(), "--no-checkout must leave working tree unpopulated");

    sparse_checkout_init_non_cone(&wt).await.expect("sparse-checkout init --no-cone");
    sparse_checkout_set(&wt, &["/*", "!/vendor/large-assets/", "!/testdata/blobs/"])
        .await
        .expect("sparse-checkout set excludes");
    checkout_head(&wt).await.expect("checkout HEAD");

    assert!(wt.join("Cargo.toml").exists());
    assert!(wt.join("src/lib.rs").exists());
    assert!(!wt.join("vendor/large-assets/blob.bin").exists());
    assert!(!wt.join("testdata/blobs/sample.dat").exists());
    assert_eq!(current_branch(&wt).await.expect("branch"), "topic/exclude");
    assert!(status_porcelain(&wt).await.expect("status").trim().is_empty());

    assert!(main.join("vendor/large-assets/blob.bin").exists());
    assert!(main.join("testdata/blobs/sample.dat").exists());
    assert_eq!(std::fs::read_to_string(main.join(".gitignore")).expect("main gitignore"), gitignore_before);
}

#[tokio::test]
async fn no_checkout_existing_branch_with_whitelist_sparse_patterns_and_empty_refusal() {
    let s = scratch();
    let main = seed_repo(&s.0);
    git(&main, &["branch", "topic/sparse", "main"]);
    let wt = s.0.join("wt-sparse");

    worktree_add_no_checkout(&main, &wt, "topic/sparse", None).await.expect("attach existing branch --no-checkout");
    sparse_checkout_init_non_cone(&wt).await.expect("sparse-checkout init --no-cone");

    let empty: [&str; 0] = [];
    let err = sparse_checkout_set(&wt, &empty).await.expect_err("empty sparse patterns must fail closed");
    assert_eq!(err.kind, KIND_GIT);

    let rules = vec!["/src/".to_string(), "/Cargo.toml".to_string()];
    sparse_checkout_set(&wt, &rules).await.expect("sparse-checkout set whitelist");
    checkout_head(&wt).await.expect("checkout HEAD");

    assert!(wt.join("Cargo.toml").exists());
    assert!(wt.join("src/lib.rs").exists());
    assert!(!wt.join(".gitignore").exists());
    assert!(!wt.join("vendor").exists());
    assert!(!wt.join("testdata").exists());
    assert_eq!(current_branch(&wt).await.expect("branch"), "topic/sparse");
    assert!(status_porcelain(&wt).await.expect("status").trim().is_empty());
}

#[tokio::test]
async fn ls_ignored_untracked_returns_nul_parsed_entries_including_utf8_and_symlinks() {
    let s = scratch();
    let main = seed_repo(&s.0);
    std::fs::create_dir_all(main.join("ignored/sub")).expect("ignored dir");
    std::fs::write(main.join("ignored/sub/space name 中文.log"), "log\n").expect("ignored utf8 file");
    std::fs::write(main.join("scratch.tmp"), "tmp\n").expect("ignored tmp file");
    std::fs::write(main.join("untracked.txt"), "plain\n").expect("non-ignored untracked file");

    #[cfg(unix)]
    {
        let external = s.0.join("external-shared");
        std::fs::create_dir_all(&external).expect("external dir");
        std::fs::write(external.join("dataset.bin"), "data\n").expect("external file");
        std::os::unix::fs::symlink(&external, main.join("shared_link")).expect("create dir symlink");
    }

    let mut entries = ls_ignored_untracked(&main).await.expect("ls ignored untracked");
    entries.sort();

    assert!(entries.contains(&"ignored/sub/space name 中文.log".to_string()), "{entries:?}");
    assert!(entries.contains(&"scratch.tmp".to_string()), "{entries:?}");
    assert!(!entries.contains(&"untracked.txt".to_string()), "{entries:?}");
    assert!(!entries.contains(&"src/lib.rs".to_string()), "{entries:?}");

    #[cfg(unix)]
    {
        assert!(entries.contains(&"shared_link".to_string()), "{entries:?}");
        assert!(!entries.iter().any(|entry| entry.starts_with("shared_link/")), "{entries:?}");
    }
}

#[tokio::test]
async fn ls_tracked_under_and_check_ignore_probe_main_checkout_paths_and_fail_closed() {
    let s = scratch();
    let main = seed_repo(&s.0);

    let mut tracked_src = ls_tracked_under(&main, "src").await.expect("ls tracked under src");
    tracked_src.sort();
    assert_eq!(tracked_src, vec!["src/lib.rs".to_string(), "src/中文 file.rs".to_string()]);

    let tracked_results = ls_tracked_under(&main, "results").await.expect("ls tracked under untracked base");
    assert!(tracked_results.is_empty(), "{tracked_results:?}");

    assert!(check_ignore(&main, "results/").await.expect("results/ is ignored"));
    assert!(check_ignore(&main, "results/run-1").await.expect("results/run-1 is ignored"));
    assert!(!check_ignore(&main, "src/lib.rs").await.expect("tracked file is not ignored"));
    assert!(!check_ignore(&main, "untracked_base/").await.expect("unlisted base is not ignored"));

    let outside_tracked = ls_tracked_under(&main, "../outside").await.expect_err("outside path must fail closed");
    assert_eq!(outside_tracked.kind, KIND_GIT);

    let outside_ignored = check_ignore(&main, "../outside").await.expect_err("outside check-ignore must fail closed");
    assert_eq!(outside_ignored.kind, KIND_GIT);

    let non_repo = s.0.join("not-a-repo");
    std::fs::create_dir_all(&non_repo).expect("non-repo dir");
    let non_repo_err = check_ignore(&non_repo, "results/").await.expect_err("non-repo must fail closed");
    assert_eq!(non_repo_err.kind, KIND_GIT);
}

#[tokio::test]
async fn ls_hidden_index_flags_detects_skip_worktree_and_assume_unchanged() {
    let s = scratch();
    let main = seed_repo(&s.0);

    assert!(ls_hidden_index_flags(&main).await.expect("clean flags").is_empty());

    git(&main, &["update-index", "--skip-worktree", "vendor/large-assets/blob.bin"]);
    git(&main, &["update-index", "--assume-unchanged", "src/中文 file.rs"]);

    let mut flagged = ls_hidden_index_flags(&main).await.expect("hidden flags");
    flagged.sort_by(|a, b| a.path.cmp(&b.path));
    assert_eq!(
        flagged,
        vec![
            HiddenIndexEntry { flag: HiddenIndexFlag::AssumeUnchanged, path: "src/中文 file.rs".to_string() },
            HiddenIndexEntry { flag: HiddenIndexFlag::SkipWorktree, path: "vendor/large-assets/blob.bin".to_string() },
        ]
    );
    assert_eq!(HiddenIndexFlag::SkipWorktree.as_str(), "skip-worktree");
    assert_eq!(HiddenIndexFlag::AssumeUnchanged.as_str(), "assume-unchanged");

    git(&main, &["update-index", "--no-skip-worktree", "vendor/large-assets/blob.bin"]);
    git(&main, &["update-index", "--no-assume-unchanged", "src/中文 file.rs"]);
    assert!(ls_hidden_index_flags(&main).await.expect("cleared flags").is_empty());
}

#[tokio::test]
async fn timeout_returns_typed_git_failed_error() {
    let s = scratch();
    let main = seed_repo(&s.0);
    let err =
        run_git_with_timeout(&main, &["ls-files", "--others", "--ignored", "--exclude-standard", "-z"], Duration::ZERO)
            .await
            .expect_err("zero timeout must fail");
    assert_eq!(err.kind, KIND_GIT);
    assert!(err.message.contains("timed out"), "{}", err.message);
}
