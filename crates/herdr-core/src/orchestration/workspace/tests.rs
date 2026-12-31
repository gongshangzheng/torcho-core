use super::*;
use std::process::Command;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    let dir = std::env::temp_dir().join(format!("hc-ws-test-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    Scratch(dir)
}

fn git(cwd: &Path, args: &[&str]) {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
    assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
}

/// A throwaway repository with one commit on `main`, plus a root slot.
fn repo(base: &Path) -> (PathBuf, PathBuf) {
    let main = base.join("main");
    std::fs::create_dir_all(&main).expect("repo dir");
    git(&main, &["init", "-b", "main"]);
    git(&main, &["config", "user.email", "test@example.invalid"]);
    git(&main, &["config", "user.name", "Test"]);
    std::fs::write(main.join("file.txt"), "one\n").expect("seed file");
    git(&main, &["add", "."]);
    git(&main, &["commit", "-m", "one"]);
    (main, base.join("root"))
}

async fn registered(scratch: &Scratch) -> (Table, CoreStore, PathBuf, PathBuf, RepoRecord) {
    let (main, root) = repo(&scratch.0);
    let mut table = Table::default();
    let mut core = CoreStore::empty();
    let record = table.register_repository(&mut core, &main, 1000).await.expect("register");
    (table, core, main, root, record)
}

#[tokio::test]
async fn register_two_checkouts_one_repo() {
    let s = scratch();
    let (mut table, mut core, main, _root, repo) = registered(&s).await;
    // A linked worktree of the same repository, created by hand.
    let linked = s.0.join("linked");
    git(&main, &["worktree", "add", "-b", "side", linked.to_str().expect("utf8")]);
    let again = table.register_repository(&mut core, &linked, 2000).await.expect("second checkout resolves");
    assert_eq!(again.repo_id, repo.repo_id, "two checkouts of one repository are one repo");
    assert_eq!(table.repos.len(), 1);
    assert_eq!(core.repos().len(), 1, "the repository is registered directly in CoreStore");
    assert_eq!(again.name, "main", "the repository name is its directory name");
    assert_eq!(again.common_dir, repo.common_dir);
    assert_eq!(again.registered_ms, 1000, "the first registration stands");
}

#[tokio::test]
async fn create_fresh_generation1_at_the_root_path() {
    let s = scratch();
    let (mut table, mut core, main, root, repo) = registered(&s).await;
    let outcome = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("create");
    assert!(!outcome.reused);
    let record = &outcome.record;
    assert_eq!(record.workspace_id.len(), 24, "24 hex chars, minted once");
    assert!(record.workspace_id.chars().all(|c| c.is_ascii_hexdigit()));
    assert_eq!(record.generation, 1);
    assert_eq!(record.repo_id, repo.repo_id);
    assert_eq!(record.path, root.join("main").join("alpha").to_string_lossy());
    assert_eq!(record.branch, "topic/alpha");
    assert_eq!(record.created_ms, 3000);
    assert_eq!(record.name, "alpha");
    assert!(Path::new(&record.path).join("file.txt").exists());
    let listed = git::worktree_list(&main).await.expect("list");
    assert!(listed.iter().any(|e| e.branch.as_deref() == Some("refs/heads/topic/alpha")));
    assert!(core.worktree(&record.workspace_id).is_some(), "the record is written directly to CoreStore");
}

#[tokio::test]
async fn path_reuse_new_identity() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let first = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("first create")
        .record;
    // Remove the record and the worktree, leaving the branch behind.
    let _ = table.remove_workspace(&mut core, &first.workspace_id);
    assert!(core.worktree(&first.workspace_id).is_none());
    git::worktree_remove(&main, Path::new(&first.path)).await.expect("remove worktree");
    assert!(!Path::new(&first.path).exists());

    let second = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 4000)
        .await
        .expect("create again on the same path")
        .record;
    assert_ne!(second.workspace_id, first.workspace_id, "a reused path is a new workspace, never the old identity");
    assert_eq!(second.generation, 1);
    assert_eq!(second.path, first.path);
}

#[tokio::test]
async fn name_escaping_the_root_is_refused_and_creates_nothing() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let err = create_workspace(&mut table, &mut core, &root, &main, "../evil", "topic/x", "main", 3000)
        .await
        .expect_err("escape refused");
    assert_eq!(err.kind, KIND_NAME);
    assert!(!s.0.join("evil").exists(), "nothing was created outside the root");
    assert!(table.workspaces.is_empty());
}

#[tokio::test]
async fn occupied_path_is_refused_and_left_untouched() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let target = root.join("main").join("alpha");
    std::fs::create_dir_all(&target).expect("occupy");
    std::fs::write(target.join("sentinel.txt"), "mine\n").expect("sentinel");
    let err = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect_err("occupied path refused");
    assert_eq!(err.kind, KIND_EXISTS);
    assert_eq!(std::fs::read_to_string(target.join("sentinel.txt")).expect("sentinel intact"), "mine\n");
    assert!(table.workspaces.is_empty(), "no record was written");
}

#[tokio::test]
async fn branch_held_by_a_managed_workspace_is_refused() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000).await.expect("first");
    let err = create_workspace(&mut table, &mut core, &root, &main, "beta", "topic/alpha", "main", 3000)
        .await
        .expect_err("held branch refused");
    assert_eq!(err.kind, KIND_BRANCH_HELD);
    assert!(err.message.contains("topic/alpha"), "names the branch: {}", err.message);
    assert!(!root.join("main/beta").exists(), "the second worktree was never created");
    assert_eq!(table.workspaces.len(), 1);
}

#[tokio::test]
async fn existing_branch_is_attached_without_reset() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    // Advance a pre-existing branch one commit beyond main.
    git(&main, &["branch", "feature"]);
    let head_before = git::verify_commit(&main, "feature").await.expect("feature head");
    let main_head = git::verify_commit(&main, "main").await.expect("main head");
    assert_eq!(head_before, main_head);
    // Put feature ahead through a hand-made worktree, then remove it.
    let ahead = s.0.join("ahead");
    git(&main, &["worktree", "add", ahead.to_str().expect("utf8"), "feature"]);
    std::fs::write(ahead.join("file.txt"), "two\n").expect("advance");
    git(&ahead, &["commit", "-am", "two"]);
    let feature_head = git::verify_commit(&main, "feature").await.expect("advanced feature");
    assert_ne!(feature_head, main_head);
    git(&main, &["worktree", "remove", ahead.to_str().expect("utf8")]);

    let outcome = create_workspace(&mut table, &mut core, &root, &main, "alpha", "feature", "main", 3000)
        .await
        .expect("attach existing branch");
    assert!(!outcome.reused);
    let at = Path::new(&outcome.record.path);
    assert_eq!(
        std::fs::read_to_string(at.join("file.txt")).expect("advanced content"),
        "two\n",
        "the branch was attached as it stood, not reset to the base"
    );
    assert_eq!(git::verify_commit(at, "HEAD").await.expect("workspace head"), feature_head);
}

#[tokio::test]
async fn identical_recreation_reuses_the_record() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let first = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("first");
    let again = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 4000)
        .await
        .expect("identical again");
    assert!(again.reused);
    assert_eq!(again.record.workspace_id, first.record.workspace_id);
    assert_eq!(again.record.generation, 1, "reuse does not bump the generation");
    assert_eq!(table.workspaces.len(), 1);
}

#[tokio::test]
async fn unregistered_repository_is_refused() {
    let s = scratch();
    let (main, root) = repo(&s.0);
    let mut table = Table::default();
    let mut core = CoreStore::empty();
    let err = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect_err("registration required");
    assert_eq!(err.kind, KIND_NOT_REGISTERED);
    assert!(!root.join("main/alpha").exists());
}

#[tokio::test]
async fn unwritable_target_leaves_no_half_created_workspace() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    // The repository slot the workspace would be created under is a regular
    // file, so the worktree add cannot write its target.
    std::fs::create_dir_all(&root).expect("root");
    let slot = root.join("main");
    std::fs::write(&slot, "not a directory\n").expect("blocker file");
    let err = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect_err("unwritable target refused");
    assert_eq!(err.kind, crate::orchestration::git::KIND_GIT, "the git refusal is typed: {}", err.message);
    assert!(table.workspaces.is_empty(), "no record for a workspace that does not exist");
    assert_eq!(std::fs::read_to_string(&slot).expect("blocker intact"), "not a directory\n");
    let listed = git::worktree_list(&main).await.expect("list");
    assert!(
        !listed.iter().any(|e| e.path.to_string_lossy().contains("alpha")),
        "no half-created worktree is registered"
    );
    assert!(!git::branch_exists(&main, "topic/alpha").await, "the branch was not left behind either");
}

#[tokio::test]
async fn generation_rises_on_a_metadata_change() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let record = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("create")
        .record;
    assert_eq!(table.bump_generation(&mut core, &record.workspace_id).expect("bump"), 2);
    assert_eq!(table.workspaces[&record.workspace_id].generation, 2);
    assert_eq!(core.worktree(&record.workspace_id).expect("core worktree").generation, 2);
    assert_eq!(table.bump_generation(&mut core, &record.workspace_id).expect("bump again"), 3);
    assert_eq!(core.worktree(&record.workspace_id).expect("core worktree").generation, 3);
}

#[tokio::test]
async fn workspace_mutations_persist_to_core_store_without_legacy_sync() {
    let s = scratch();
    let (mut table, mut core, main, root, repo) = registered(&s).await;
    let record = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("create")
        .record;
    assert_eq!(core.repos().get(&repo.repo_id), Some(&repo));
    let handle = core.worktree_handle(&record.workspace_id).expect("worktree handle bound").to_string();

    let dir = s.0.join("core-state");
    core.save(&dir).expect("save core state");
    let reloaded = CoreStore::load(&dir).expect("reload core state");
    assert_eq!(reloaded.worktree(&record.workspace_id).expect("worktree persisted").branch, "topic/alpha");
    assert_eq!(reloaded.repo(&repo.repo_id), Some(&repo));
    assert_eq!(reloaded.worktree_handle(&record.workspace_id), Some(handle.as_str()));

    assert_eq!(table.bump_generation(&mut core, &record.workspace_id).expect("bump"), 2);
    core.save(&dir).expect("save bumped generation");
    let reloaded = CoreStore::load(&dir).expect("reload bumped generation");
    assert_eq!(reloaded.worktree(&record.workspace_id).expect("bumped worktree").generation, 2);

    table.remove_workspace(&mut core, &record.workspace_id).expect("removed record");
    assert!(core.worktree(&record.workspace_id).is_none());
    assert!(core.worktree_handle(&record.workspace_id).is_none());
    assert!(core.state().retired_worktree_handles.contains(&handle));
}

#[tokio::test]
async fn unknown_base_ref_is_refused_before_any_creation() {
    let s = scratch();
    let (mut table, mut core, main, root, _repo) = registered(&s).await;
    let err = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "no-such-ref", 3000)
        .await
        .expect_err("base must exist");
    assert_eq!(err.kind, crate::orchestration::git::KIND_GIT);
    assert!(!root.join("main/alpha").exists());
    assert!(table.workspaces.is_empty());
}

#[test]
fn workspace_path_uses_one_repo_slot_under_an_absolute_root() {
    let root = Path::new("/var/tmp/worktrees");
    assert_eq!(
        workspace_path(root, "torcho-core", "mussel").unwrap(),
        PathBuf::from("/var/tmp/worktrees/torcho-core/mussel")
    );
    assert_eq!(
        workspace_path(root, "my repo", "my workspace").unwrap(),
        PathBuf::from("/var/tmp/worktrees/my repo/my workspace")
    );
    for (repo_name, name) in [
        ("..", "ws"),
        ("repo/slot", "ws"),
        ("repo\\slot", "ws"),
        ("repo", "../ws"),
        ("repo", "ws/bad"),
        ("repo", "ws\\bad"),
        (".", "ws"),
        ("repo", "."),
    ] {
        assert_eq!(workspace_path(root, repo_name, name).unwrap_err().kind, KIND_NAME, "{repo_name}/{name}");
    }
    assert_eq!(workspace_path(Path::new("relative/root"), "repo", "ws").unwrap_err().kind, KIND_NAME);
    assert_eq!(workspace_path(Path::new("/var/tmp/../worktrees"), "repo", "ws").unwrap_err().kind, KIND_NAME);
}

#[tokio::test]
async fn slot_name_refuses_an_unusable_name() {
    for common in ["/", "/.git"] {
        let err = slot_name_for(Path::new(common)).expect_err("no usable name");
        assert_eq!(err.kind, KIND_NAME);
        assert!(err.message.contains(common), "names the path: {}", err.message);
    }
}

fn working_repo(dir: &Path) -> PathBuf {
    std::fs::create_dir_all(dir).expect("repo dir");
    git(dir, &["init", "-b", "main"]);
    git(dir, &["config", "user.email", "test@example.invalid"]);
    git(dir, &["config", "user.name", "Test"]);
    std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
    git(dir, &["add", "."]);
    git(dir, &["commit", "-m", "one"]);
    dir.to_path_buf()
}

#[tokio::test]
async fn name_collision_gets_a_suffixed_slot_and_distinct_workspaces() {
    let s = scratch();
    // Two different working trees, both named `release`, in different
    // parent directories: both compute the slot name `release`.
    let first_dir = working_repo(&s.0.join("a/release"));
    let second_dir = working_repo(&s.0.join("b/release"));

    let root = s.0.join("root");
    let mut table = Table::default();
    let mut core = CoreStore::empty();
    let first = table.register_repository(&mut core, &first_dir, 1000).await.expect("register first");
    assert_eq!(first.name, "release");
    let second = table.register_repository(&mut core, &second_dir, 2000).await.expect("register second");
    assert_ne!(second.repo_id, first.repo_id, "different repositories");
    assert_ne!(second.name, first.name, "the collision is explicit in the stored slot name");
    assert!(second.name.starts_with("release-"), "suffixed slot name: {}", second.name);
    assert_eq!(&second.name["release-".len()..], &second.repo_id[..4], "the suffix derives from the repo_id");

    let one = create_workspace(&mut table, &mut core, &root, &first_dir, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("workspace in first")
        .record;
    let two = create_workspace(&mut table, &mut core, &root, &second_dir, "beta", "topic/beta", "main", 3000)
        .await
        .expect("workspace in second")
        .record;
    assert_ne!(one.path, two.path, "distinct slots, distinct workspaces");
    assert_eq!(Path::new(&one.path), root.join("release").join("alpha"));
    assert_eq!(Path::new(&two.path), root.join(&second.name).join("beta"));
    assert!(Path::new(&one.path).join("file.txt").exists());
    assert!(Path::new(&two.path).join("file.txt").exists());
}

#[tokio::test]
async fn bare_repository_registration_is_refused() {
    let s = scratch();
    let working = working_repo(&s.0.join("release"));
    let bare = s.0.join("release.git");
    let out = Command::new("git").arg("clone").arg("--bare").arg(&working).arg(&bare).output().expect("clone bare");
    assert!(out.status.success(), "clone --bare failed: {}", String::from_utf8_lossy(&out.stderr));

    let mut table = Table::default();
    let mut core = CoreStore::empty();
    let err = table.register_repository(&mut core, &bare, 1000).await.expect_err("bare repositories are refused");
    assert_eq!(err.kind, KIND_BARE);
    assert!(err.message.contains("bare"), "names the refusal: {}", err.message);
    assert!(err.message.contains(bare.to_string_lossy().as_ref() as &str), "names the path: {}", err.message);
    assert!(table.repos.is_empty(), "nothing was registered");
}

#[tokio::test]
async fn main_worktree_derivation_agrees_for_checkout_and_linked_worktree() {
    let s = scratch();
    let (main, _root) = repo(&s.0);
    let expected = main.canonicalize().expect("main canonical");
    let from_main = git::main_worktree(&git::common_dir(&main).await.expect("common")).await.expect("derive from main");
    assert_eq!(from_main.canonicalize().expect("derived canonical"), expected);

    let linked = s.0.join("linked");
    git(&main, &["worktree", "add", "-b", "side", linked.to_str().expect("utf8")]);
    let from_linked = git::main_worktree(&git::common_dir(&linked).await.expect("common via linked"))
        .await
        .expect("derive via linked");
    assert_eq!(
        from_linked.canonicalize().expect("derived canonical"),
        expected,
        "a linked worktree resolves to the same main worktree"
    );
}

async fn preflight_setup(s: &Scratch) -> (Table, CoreStore, PathBuf, WorkspaceRecord) {
    let (mut table, mut core, main, root, _repo) = registered(s).await;
    let record = create_workspace(&mut table, &mut core, &root, &main, "alpha", "topic/alpha", "main", 3000)
        .await
        .expect("create")
        .record;
    (table, core, main, record)
}

fn item<'a>(report: &'a PreflightReport, name: &str) -> &'a PreflightItem {
    report.items.iter().find(|i| i.name == name).expect("item present")
}

#[tokio::test]
async fn preflight_clean_workspace_passes_all_six() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("preflight runs");
    assert!(report.passed(), "all six pass: {:?}", report.items.iter().filter(|i| i.blocked).collect::<Vec<_>>());
    assert_eq!(report.items.len(), 6);
    assert!(!item(&report, "barrier").blocked);
    assert!(item(&report, "barrier").fact.contains(".recovery-barrier.json"));
}

#[tokio::test]
async fn preflight_dirty_blocks_with_the_changed_paths() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty the tree");
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("runs");
    let dirty = item(&report, "uncommitted");
    assert!(dirty.blocked);
    assert!(dirty.fact.contains("file.txt"), "names the changed path: {}", dirty.fact);
    assert_eq!(report.refusal().expect("refusal").kind, "workspace_dirty");
    assert!(!item(&report, "unmerged").blocked, "the other items still report");
}

#[tokio::test]
async fn preflight_unmerged_blocks_with_the_commit_count() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    let ws = Path::new(&record.path);
    std::fs::write(ws.join("file.txt"), "two\n").expect("change");
    git(ws, &["commit", "-am", "two"]);
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("runs");
    let unmerged = item(&report, "unmerged");
    assert!(unmerged.blocked, "{unmerged:?}");
    assert!(unmerged.fact.contains("1 commit"), "names the count: {}", unmerged.fact);
    assert!(!item(&report, "uncommitted").blocked, "committed, so clean");
}

#[tokio::test]
async fn preflight_git_lock_blocks_naming_the_lock_file() {
    let s = scratch();
    let (table, _core, main, record) = preflight_setup(&s).await;
    std::fs::write(main.join(".git/index.lock"), "").expect("plant lock");
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("runs");
    let lock = item(&report, "git lock");
    assert!(lock.blocked);
    assert!(lock.fact.contains("index.lock"), "names the lock: {}", lock.fact);
}

#[tokio::test]
async fn preflight_external_process_is_advisory_not_hard_block() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    let ws = Path::new(&record.path);
    std::fs::create_dir_all(ws.join("sub")).expect("subdir");
    let mut sleeper =
        Command::new("sleep").arg("60").current_dir(ws.join("sub")).spawn().expect("spawn sleeper in tree");
    let pid = sleeper.id();
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("runs");
    sleeper.kill().expect("kill sleeper by exact pid");
    let _ = sleeper.wait();
    let occupancy = item(&report, "occupancy");
    assert!(report.passed(), "external process without authoritative holding must not hard-block: {occupancy:?}");
    assert!(!occupancy.blocked, "{occupancy:?}");
    #[cfg(unix)]
    assert!(
        report
            .advisory_diagnostics
            .iter()
            .any(|d| d.code == "external_processes_observed" && d.message.contains(&pid.to_string())),
        "records advisory pid {pid}: {:?}",
        report.advisory_diagnostics
    );
    #[cfg(not(unix))]
    let _ = pid;
}

#[tokio::test]
async fn preflight_barrier_refuses_the_whole_preflight_first() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    // Dirty the tree too: the barrier refusal must win over every item.
    std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty");
    let barrier_path = s.0.join(".recovery-barrier.json");
    std::fs::write(&barrier_path, "{}").expect("barrier");
    let err = preflight(&table, &barrier_path, &record.workspace_id, "main", &[std::process::id()])
        .await
        .expect_err("barrier refuses outright");
    assert_eq!(err.kind, "recovery_required");
    assert!(err.message.contains(".recovery-barrier.json"), "names the barrier: {}", err.message);
}

#[tokio::test]
async fn preflight_missing_worktree_blocks_rather_than_passes() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    std::fs::remove_dir_all(&record.path).expect("remove the worktree dir");
    let report = preflight(
        &table,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("runs");
    assert!(item(&report, "uncommitted").blocked, "an unevaluable item blocks: {:?}", item(&report, "uncommitted"));
}

#[test]
fn preflight_without_the_mandatory_items_never_passes() {
    let empty = PreflightReport {
        workspace_id: "ws-empty".into(),
        items: Vec::new(),
        preserved: Vec::new(),
        advisory_diagnostics: Vec::new(),
    };
    assert!(!empty.passed(), "an empty result set is not a pass");
    let refusal = empty.refusal().expect("an empty result set refuses");
    assert_eq!(refusal.kind, KIND_MISSING_CHECKS);
    assert!(refusal.message.contains("ws-empty"), "names the workspace: {}", refusal.message);
    assert!(refusal.message.contains("uncommitted"), "names the missing items: {}", refusal.message);

    let partial = PreflightReport {
        items: vec![PreflightItem {
            name: "uncommitted",
            kind: PreflightItem::KIND_WORKSPACE_DIRTY,
            hint: String::new(),
            blocked: false,
            fact: "git status --porcelain and hidden index flags are clean".into(),
        }],
        ..empty
    };
    assert!(!partial.passed(), "one passing item is not the six-item set");
    assert_eq!(partial.refusal().expect("missing items refuse").kind, KIND_MISSING_CHECKS);
}

#[tokio::test]
async fn preflight_refuses_when_the_barrier_state_cannot_be_read() {
    let s = scratch();
    let (table, _core, _main, record) = preflight_setup(&s).await;
    let barrier_path = s.0.join(format!("unreadable-{}", crate::platform::random_hex()));
    let unreadable = barrier_path.join("\0inside");
    let err = preflight(&table, &unreadable, &record.workspace_id, "main", &[std::process::id()])
        .await
        .expect_err("an unreadable barrier state refuses before sampling");
    assert_eq!(err.kind, PreflightItem::KIND_RECOVERY_REQUIRED, "{err:?}");
    assert!(err.message.contains("cannot establish"), "names the failed observation: {}", err.message);
}

#[test]
fn a_request_from_another_machine_is_a_space_mismatch() {
    check_space(None, None).expect("a request from this core is its own space");
    let credential = check_space(None, Some("laptop")).expect_err("a remote run's credential holds another space");
    assert_eq!(credential.kind, KIND_SPACE_MISMATCH);
    assert!(credential.message.contains("laptop"), "names the machine: {}", credential.message);
    let caller = check_space(Some("desk"), None).expect_err("a foreign line carries no workspace binding");
    assert_eq!(caller.kind, KIND_SPACE_MISMATCH);
    assert!(caller.message.contains("desk"), "names the machine: {}", caller.message);
}

fn commit_in(dir: &Path, file: &str, content: &str, message: &str) {
    std::fs::write(dir.join(file), content).expect("write change");
    git(dir, &["add", file]);
    git(dir, &["commit", "-m", message]);
}

fn noop_hook(_step: &str, _id: &str) {}

#[tokio::test]
async fn merge_fast_forward_bumps_generation() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    let ws = Path::new(&record.path);
    commit_in(ws, "file.txt", "two\n", "two");
    let ws_head = git::verify_commit(ws, "HEAD").await.expect("ws head");
    let locks = MergeLocks::new();
    let outcome =
        merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(&mut core, id))
            .await
            .expect("fast-forward merge");
    assert!(outcome.fast_forward);
    assert_eq!(outcome.head_after, ws_head);
    assert_eq!(outcome.generation, 2, "the merge raised the record generation");
    assert_eq!(table.workspaces[&record.workspace_id].generation, 2);
    assert_eq!(core.worktree(&record.workspace_id).expect("core worktree").generation, 2);
    assert_eq!(git::verify_commit(&main, "HEAD").await.expect("main head"), ws_head);
    assert!(git::status_porcelain(&main).await.expect("status").trim().is_empty());
}

#[tokio::test]
async fn merge_clean_non_fast_forward() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    commit_in(Path::new(&record.path), "file.txt", "ws\n", "ws change");
    commit_in(&main, "other.txt", "main\n", "main change");
    let locks = MergeLocks::new();
    let outcome =
        merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(&mut core, id))
            .await
            .expect("clean merge");
    assert!(!outcome.fast_forward, "both sides moved: a merge commit, not a fast-forward");
    assert_eq!(std::fs::read_to_string(main.join("file.txt")).expect("ws change present"), "ws\n");
    assert_eq!(std::fs::read_to_string(main.join("other.txt")).expect("main change present"), "main\n");
    assert!(git::status_porcelain(&main).await.expect("status").trim().is_empty());
}

#[tokio::test]
async fn merge_conflict_aborts_and_leaves_the_target_untouched() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    commit_in(&main, "file.txt", "main version\n", "main rewrites");
    commit_in(Path::new(&record.path), "file.txt", "ws version\n", "ws rewrites");
    let head_before = git::verify_commit(&main, "HEAD").await.expect("main head before");
    let locks = MergeLocks::new();
    let err =
        merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(&mut core, id))
            .await
            .expect_err("conflicting merge refused");
    assert_eq!(err.kind, KIND_MERGE_CONFLICT);
    assert!(err.message.contains("file.txt"), "names the conflicted path: {}", err.message);
    assert_eq!(
        git::verify_commit(&main, "HEAD").await.expect("main head after"),
        head_before,
        "the target head is unchanged"
    );
    assert!(
        git::status_porcelain(&main).await.expect("status").trim().is_empty(),
        "the aborted merge left a clean tree"
    );
    assert_eq!(table.workspaces[&record.workspace_id].generation, 1, "a refused merge does not bump the generation");
}

#[tokio::test]
async fn merge_refuses_when_the_main_checkout_is_on_another_branch() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    commit_in(Path::new(&record.path), "file.txt", "two\n", "two");
    git(&main, &["switch", "-c", "other"]);
    let head_before = git::verify_commit(&main, "HEAD").await.expect("head before");
    let locks = MergeLocks::new();
    let err =
        merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(&mut core, id))
            .await
            .expect_err("wrong target branch refused");
    assert_eq!(err.kind, KIND_MERGE_TARGET);
    assert!(err.message.contains("other") && err.message.contains("main"), "names both branches: {}", err.message);
    assert_eq!(git::verify_commit(&main, "HEAD").await.expect("head after"), head_before, "nothing was merged");
    assert_eq!(git::current_branch(&main).await.expect("current branch"), "other");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_merges_of_one_repo_do_not_interleave() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    let s = scratch();
    let (mut table, mut core, main, _record) = preflight_setup(&s).await;
    let second = create_workspace(&mut table, &mut core, &s.0.join("root"), &main, "beta", "topic/beta", "main", 3000)
        .await
        .expect("second workspace")
        .record;
    let first = table.workspaces.values().find(|w| w.name == "alpha").expect("first").clone();
    commit_in(Path::new(&first.path), "a.txt", "a\n", "a change");
    commit_in(Path::new(&second.path), "b.txt", "b\n", "b change");

    let shared = Arc::new(Mutex::new((table, core)));
    let locks = Arc::new(MergeLocks::new());
    let seq = Arc::new(AtomicU64::new(0));
    let events: Arc<Mutex<Vec<(u64, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let hook = {
        let seq = seq.clone();
        let events = events.clone();
        move |step: &str, id: &str| {
            events.lock().expect("events").push((seq.fetch_add(1, Ordering::SeqCst), step.to_string(), id.to_string()));
        }
    };
    let bump_for = |shared: &Arc<Mutex<(Table, CoreStore)>>| {
        let shared = shared.clone();
        move |id: &str| {
            let mut guard = shared.lock().expect("tables");
            let (table, core) = &mut *guard;
            table.bump_generation(core, id)
        }
    };
    let (res_a, res_b) = tokio::join!(
        merge_workspace(&locks, &first, &main, Some("main"), &hook, bump_for(&shared)),
        merge_workspace(&locks, &second, &main, Some("main"), &hook, bump_for(&shared)),
    );
    res_a.expect("first merge lands");
    res_b.expect("second merge lands after it");
    let events = events.lock().expect("events");
    let interval = |id: &str| {
        let enter = events.iter().find(|(_, step, w)| w == id && step == "enter").expect("enter").0;
        let leave = events.iter().find(|(_, step, w)| w == id && step == "leave").expect("leave").0;
        (enter, leave)
    };
    let (enter_a, leave_a) = interval(&first.workspace_id);
    let (enter_b, leave_b) = interval(&second.workspace_id);
    assert!(
        leave_a < enter_b || leave_b < enter_a,
        "same-repository critical sections are disjoint: a {enter_a}..{leave_a}, b {enter_b}..{leave_b}"
    );
    assert!(main.join("a.txt").exists() && main.join("b.txt").exists(), "both merges are in");
}

#[tokio::test]
async fn remove_success_leaves_no_directory_branch_or_record() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    let removed = remove_workspace(
        &mut table,
        &mut core,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect("clean removal");
    assert_eq!(removed.workspace_id, record.workspace_id);
    assert!(!Path::new(&record.path).exists(), "the directory is gone");
    assert!(!git::branch_exists(&main, &record.branch).await, "the branch is deleted");
    assert!(!table.workspaces.contains_key(&record.workspace_id), "the record is gone");
    assert!(core.worktree(&record.workspace_id).is_none(), "the CoreStore record is gone");
    let listed = git::worktree_list(&main).await.expect("list");
    assert!(!listed.iter().any(|e| e.path == Path::new(&record.path)), "no worktree registration remains");
}

#[tokio::test]
async fn remove_refuses_on_a_dirty_tree() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty");
    let err = remove_workspace(
        &mut table,
        &mut core,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("dirty refused");
    assert_eq!(err.kind, "workspace_dirty");
    assert!(
        Path::new(&record.path).exists()
            && table.workspaces.contains_key(&record.workspace_id)
            && git::branch_exists(&main, &record.branch).await,
        "nothing changed"
    );
}

#[tokio::test]
async fn remove_refuses_on_an_unmerged_branch() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    commit_in(Path::new(&record.path), "file.txt", "two\n", "two");
    let err = remove_workspace(
        &mut table,
        &mut core,
        &s.0.join(".recovery-barrier.json"),
        &record.workspace_id,
        "main",
        &[std::process::id()],
    )
    .await
    .expect_err("unmerged refused");
    assert_eq!(err.kind, "workspace_unmerged");
    assert!(
        Path::new(&record.path).exists()
            && table.workspaces.contains_key(&record.workspace_id)
            && git::branch_exists(&main, &record.branch).await,
        "nothing changed"
    );
}

#[tokio::test]
async fn remove_refuses_on_a_set_barrier() {
    let s = scratch();
    let (mut table, mut core, main, record) = preflight_setup(&s).await;
    let barrier_path = s.0.join(".recovery-barrier.json");
    std::fs::write(&barrier_path, "{}").expect("barrier");
    let err =
        remove_workspace(&mut table, &mut core, &barrier_path, &record.workspace_id, "main", &[std::process::id()])
            .await
            .expect_err("barrier refused");
    assert_eq!(err.kind, "recovery_required");
    assert!(
        Path::new(&record.path).exists()
            && table.workspaces.contains_key(&record.workspace_id)
            && git::branch_exists(&main, &record.branch).await,
        "nothing changed"
    );
}

#[cfg(unix)]
#[test]
fn common_dir_match_resolves_symlinked_spellings_and_rejects_other_repositories() {
    let s = scratch();
    let (main, _root) = repo(&s.0);
    let common = main.join(".git");
    let alias = s.0.join("alias");
    std::os::unix::fs::symlink(&common, &alias).expect("symlinked spelling of the common dir");

    let mut table = Table::default();
    let mut core = CoreStore::empty();
    let record =
        table.register_repository_with_common_dir(&mut core, &alias, 1000).expect("a symlinked spelling registers");
    assert_eq!(
        table.repo_by_common_dir(&common).expect("the resolved spelling finds the record").repo_id,
        record.repo_id
    );
    assert_eq!(
        table.register_repository_with_common_dir(&mut core, &common, 2000).expect("register again").repo_id,
        record.repo_id,
        "one repository keeps one record however its spelling resolves"
    );
    assert_eq!(table.repos.len(), 1);

    let other = s.0.join("other");
    std::fs::create_dir_all(&other).expect("repo dir");
    git(&other, &["init", "-b", "main"]);
    assert!(
        table.repo_by_common_dir(&other.join(".git")).is_none(),
        "a different repository never matches an existing record"
    );
}

#[test]
fn unreadable_file_fails_closed() {
    let s = scratch();
    let orch = s.0.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch).expect("orch dir");
    let ws_file = orch.join("workspaces.json");
    std::fs::write(&ws_file, b"{corrupt json").expect("write corrupt");

    let tables = crate::orchestration::Tables::load(&s.0).expect("Tables::load is infallible");
    assert!(tables.workspaces.unreadable.is_some(), "unreadable is recorded");
    assert!(ws_file.exists(), "corrupt workspaces.json stays unrenamed on disk");
    assert!(!ws_file.with_extension("bad").exists(), "never renamed to .bad");

    let mut table = tables.workspaces;
    let mut core = CoreStore::empty();
    let err = table.register_repository_with_common_dir(&mut core, &s.0, 1).expect_err("mutator refuses");
    assert_eq!(err.kind, "unavailable");
    let tables = crate::orchestration::Tables::load(&s.0).expect("reload");
    tables.save_dirty();
    for w in tables.writers() {
        w.flush_blocking().expect("flush");
    }
    assert_eq!(std::fs::read(&ws_file).expect("read"), b"{corrupt json", "corrupt file is never overwritten");
}

#[test]
fn valid_legacy_workspace_file_is_refused_not_loaded() {
    let s = scratch();
    let orch = s.0.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch).expect("orch dir");
    let ws_file = orch.join("workspaces.json");
    let legacy = br#"{
        "repos": {
            "repo-legacy": {
                "repo_id": "repo-legacy",
                "name": "legacy",
                "common_dir": "/legacy/.git",
                "registered_ms": 1
            }
        },
        "workspaces": {
            "wt-legacy": {
                "workspace_id": "wt-legacy",
                "generation": 1,
                "repo_id": "repo-legacy",
                "path": "/legacy/wt",
                "branch": "main",
                "created_ms": 2,
                "common_dir": "/legacy/.git",
                "name": "legacy"
            }
        }
    }"#;
    std::fs::write(&ws_file, legacy).expect("write legacy state");

    let tables = crate::orchestration::Tables::load(&s.0).expect("Tables::load is infallible");

    assert_eq!(
        tables.core_error().expect("startup error").kind,
        crate::orchestration::core_store::KIND_LEGACY_FORMAT_REFUSED
    );
    assert!(tables.workspaces.repos.is_empty(), "legacy repositories must not be loaded");
    assert!(tables.workspaces.workspaces.is_empty(), "legacy worktrees must not be loaded");
    assert!(
        tables.workspaces.unreadable.as_deref().is_some_and(|reason| reason.contains("workspaces.json")),
        "startup error must name the refused legacy file"
    );
    assert_eq!(std::fs::read(&ws_file).expect("read"), legacy, "legacy file must remain unchanged");
}

#[test]
fn out_of_root_path_is_refused_before_creating_anything() {
    let s = scratch();
    let configured = s.0.join("managed-root");
    let outside = s.0.join("outside-root");
    std::fs::create_dir_all(&configured).expect("configured");
    std::fs::create_dir_all(&outside).expect("outside");

    assert!(validate_root_containment(&configured, &configured).is_ok());
    let inside = configured.join("sub");
    assert!(validate_root_containment(&configured, &inside).is_ok());
    let err = validate_root_containment(&configured, &outside).expect_err("outside path refused");
    assert_eq!(err.kind, KIND_NAME);
    let traversal = configured.join("../outside-root");
    assert_eq!(validate_root_containment(&configured, &traversal).unwrap_err().kind, KIND_NAME);
}
