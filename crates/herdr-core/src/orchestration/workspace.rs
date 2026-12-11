//! Workspace records: registered repositories and the managed worktrees under
//! the single root. Identity is `workspace_id` and `generation`, never a path.

use crate::orchestration::git;
use crate::orchestration::types::{RepoRecord, WorkspaceFile, WorkspaceRecord};
use crate::paths::read_state;
use crate::rpc::RpcError;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

pub const FILE: &str = "workspaces.json";

/// The one managed root: worktrees live under `<root>/<repo>/<repo>/<name>`.
pub const ROOT: &str = "/Volumes/LEGION_PSSD/Developer/worktrees";

pub const KIND_NAME: &str = "invalid_workspace_name";
pub const KIND_NOT_REGISTERED: &str = "repo_not_registered";
pub const KIND_EXISTS: &str = "workspace_exists";
pub const KIND_BRANCH_HELD: &str = "branch_held";
pub const KIND_NOT_FOUND: &str = "workspace_not_found";
pub const KIND_MISMATCH: &str = "workspace_mismatch";

fn err(kind: &'static str, message: String, hint: String) -> RpcError {
    RpcError::new(kind, message, hint)
}

/// 24 hex characters from the platform CSPRNG, minted once and never reused.
pub fn mint_id() -> String {
    let mut bytes = [0u8; 12];
    crate::platform::random_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Default)]
pub struct Table {
    pub repos: BTreeMap<String, RepoRecord>,
    pub workspaces: BTreeMap<String, WorkspaceRecord>,
    dirty: AtomicBool,
}

impl Table {
    /// A missing file is an empty table; an unreadable one is quarantined and
    /// the table starts empty, as the daemon already does for documents.
    pub fn load(path: &Path) -> io::Result<Table> {
        match read_state::<WorkspaceFile>(path) {
            Ok(file) => Ok(Table { repos: file.repos, workspaces: file.workspaces, ..Default::default() }),
            Err(e) => {
                let _ = std::fs::rename(path, path.with_extension("bad"));
                eprintln!("core: cannot load workspaces, starting empty: {e}");
                Ok(Table::default())
            }
        }
    }

    pub fn snapshot(&self) -> WorkspaceFile {
        WorkspaceFile { repos: self.repos.clone(), workspaces: self.workspaces.clone() }
    }

    /// Whether a save is due: clears the flag, so a burst writes once.
    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::SeqCst);
    }

    /// The registered repository a checkout belongs to, by resolved common
    /// directory. Two checkouts of one repository resolve to one record.
    pub fn repo_for(&self, checkout: &Path) -> Result<RepoRecord, RpcError> {
        let common = git::common_dir(checkout)?;
        self.repo_by_common_dir(&common).ok_or_else(|| {
            err(
                KIND_NOT_REGISTERED,
                format!("no repository registered for common directory {}", common.display()),
                "register it first: `torcho workspace create` resolves the repository before creating".into(),
            )
        })
    }

    pub fn repo_by_common_dir(&self, common: &Path) -> Option<RepoRecord> {
        let common = common.to_string_lossy().into_owned();
        self.repos.values().find(|repo| repo.common_dir == common).cloned()
    }

    /// Records a repository by the common directory a checkout resolves to.
    /// Registering a second checkout of the same repository returns the
    /// existing record unchanged.
    pub fn register_repository(&mut self, checkout: &Path, now_ms: u64) -> Result<RepoRecord, RpcError> {
        let common = git::common_dir(checkout)?;
        if let Some(existing) = self.repo_by_common_dir(&common) {
            return Ok(existing);
        }
        // The remote identity distinguishes a fork that shares a directory
        // spelling; the common directory stays the identity either way.
        let _remote = git::remote_identity(checkout);
        let name = repo_name(&common);
        let record = RepoRecord {
            repo_id: mint_id(),
            name,
            common_dir: common.to_string_lossy().into_owned(),
            registered_ms: now_ms,
        };
        self.repos.insert(record.repo_id.clone(), record.clone());
        self.mark_dirty();
        Ok(record)
    }

    /// Raises a workspace record's generation after a metadata change.
    pub fn bump_generation(&mut self, workspace_id: &str) -> Result<u64, RpcError> {
        let record = self.workspaces.get_mut(workspace_id).ok_or_else(|| {
            err(
                KIND_NOT_FOUND,
                format!("no workspace {workspace_id}"),
                "run `torcho workspace ls` to see registered workspaces".into(),
            )
        })?;
        record.generation += 1;
        let generation = record.generation;
        self.mark_dirty();
        Ok(generation)
    }
}

/// The repository's directory name: the parent of its `.git` directory, or the
/// common directory's own last component for a bare layout.
fn repo_name(common: &Path) -> String {
    let name = |path: &Path| path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    if common.file_name().is_some_and(|n| n == ".git") {
        name(common.parent().unwrap_or(common))
    } else if common.extension().is_some_and(|ext| ext == "git") {
        name(Path::new(common.file_stem().unwrap_or_default()))
    } else {
        name(common)
    }
}

/// The managed path for a workspace name inside a repository's root slot.
pub fn workspace_path(root: &Path, repo_name: &str, name: &str) -> Result<PathBuf, RpcError> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\\')
        || Path::new(name).components().count() != 1
    {
        return Err(err(
            KIND_NAME,
            format!("workspace name {name:?} is not a single directory name"),
            "choose one directory name, for example `torcho workspace create <name> --branch <branch>`".into(),
        ));
    }
    Ok(root.join(repo_name).join(repo_name).join(name))
}

/// What a creation produced: a fresh record, or the identical record that was
/// already there (same path, branch and repository), reported as reused.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateOutcome {
    pub record: WorkspaceRecord,
    pub reused: bool,
}

/// Creates a managed worktree for `branch` from `base` and writes its record.
///
/// The repository must already be registered (by common directory). The
/// target is always `<root>/<repo>/<repo>/<name>`; an existing directory there
/// is refused and never adopted. Any failure after the worktree was added
/// removes that worktree before the error returns, so a half-created
/// workspace is never left behind.
pub fn create_workspace(
    table: &mut Table,
    root: &Path,
    checkout: &Path,
    name: &str,
    branch: &str,
    base: &str,
    now_ms: u64,
) -> Result<CreateOutcome, RpcError> {
    if branch.is_empty() || base.is_empty() {
        return Err(err(
            KIND_NAME,
            format!("branch {branch:?} and base {base:?} must both be named"),
            "name both: `torcho workspace create <name> --branch <branch> --base <ref>`".into(),
        ));
    }
    let repo = table.repo_for(checkout)?;
    let target = workspace_path(root, &repo.name, name)?;
    let target_text = target.to_string_lossy().into_owned();

    if let Some(existing) = table.workspaces.values().find(|w| w.path == target_text) {
        if existing.repo_id == repo.repo_id && existing.branch == branch {
            return Ok(CreateOutcome { record: existing.clone(), reused: true });
        }
        return Err(err(
            KIND_EXISTS,
            format!(
                "path {} is already workspace {} on branch {}",
                target.display(),
                existing.workspace_id,
                existing.branch
            ),
            "run `torcho workspace ls` to see it, or choose another name".into(),
        ));
    }
    if target.symlink_metadata().is_ok() {
        return Err(err(
            KIND_EXISTS,
            format!("{} already exists and is not a managed workspace; it will not be adopted", target.display()),
            format!("inspect `ls {}` yourself, then remove it or choose another name", target.display()),
        ));
    }
    if let Some(held) = table.workspaces.values().find(|w| w.repo_id == repo.repo_id && w.branch == branch) {
        return Err(err(
            KIND_BRANCH_HELD,
            format!("branch {branch} is already held by workspace {} at {}", held.workspace_id, held.path),
            format!("run `torcho workspace ls` and work in {}, or choose another branch", held.path),
        ));
    }

    git::verify_commit(checkout, base)?;
    let branch_existed = git::branch_exists(checkout, branch);
    if branch_existed {
        git::worktree_add_existing_branch(checkout, &target, branch)?;
    } else if let Err(e) = git::worktree_add_new_branch(checkout, &target, branch, base) {
        // `worktree add -b` creates the branch before it creates the
        // directory, so a failed add can leave a branch with no worktree.
        // Drop exactly that branch; the original refusal still returns.
        if git::branch_exists(checkout, branch) {
            let _ = git::branch_delete(checkout, branch);
        }
        return Err(e);
    }

    // From here the worktree exists on disk; every failure removes it again.
    let cleanup = |table: &Table, cause: RpcError| -> RpcError {
        match git::worktree_remove(checkout, &target) {
            Ok(()) => cause,
            Err(remove) => {
                let _ = table;
                err(
                    KIND_MISMATCH,
                    format!(
                        "{}; additionally the fresh worktree at {} could not be removed: {}",
                        cause.message,
                        target.display(),
                        remove.message
                    ),
                    format!(
                        "remove it by hand: `git -C {} worktree remove --force {}`",
                        checkout.display(),
                        target.display()
                    ),
                )
            }
        }
    };
    let listed = match git::worktree_list(checkout) {
        Ok(listed) => listed,
        Err(e) => return Err(cleanup(table, e)),
    };
    let canonical_target = target.canonicalize().unwrap_or_else(|_| target.clone());
    let verified = listed.iter().any(|entry| {
        entry.path.canonicalize().unwrap_or_else(|_| entry.path.clone()) == canonical_target
            && entry.branch.as_deref() == Some(format!("refs/heads/{branch}").as_str())
    });
    if !verified {
        return Err(cleanup(
            table,
            err(
                KIND_MISMATCH,
                format!("worktree at {} is not registered on branch {branch}", target.display()),
                format!(
                    "inspect `git -C {} worktree list --porcelain`, then run `torcho workspace ls`",
                    checkout.display()
                ),
            ),
        ));
    }

    let common = git::common_dir(checkout)?;
    let record = WorkspaceRecord {
        workspace_id: mint_id(),
        generation: 1,
        repo_id: repo.repo_id,
        path: target_text,
        branch: branch.to_string(),
        created_ms: now_ms,
        common_dir: common.to_string_lossy().into_owned(),
        name: name.to_string(),
    };
    table.workspaces.insert(record.workspace_id.clone(), record.clone());
    table.mark_dirty();
    Ok(CreateOutcome { record, reused: false })
}

#[cfg(test)]
mod tests {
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

    fn registered(scratch: &Scratch) -> (Table, PathBuf, PathBuf, RepoRecord) {
        let (main, root) = repo(&scratch.0);
        let mut table = Table::default();
        let record = table.register_repository(&main, 1000).expect("register");
        (table, main, root, record)
    }

    #[test]
    fn register_two_checkouts_one_repo() {
        let s = scratch();
        let (mut table, main, _root, repo) = registered(&s);
        // A linked worktree of the same repository, created by hand.
        let linked = s.0.join("linked");
        git(&main, &["worktree", "add", "-b", "side", linked.to_str().expect("utf8")]);
        let again = table.register_repository(&linked, 2000).expect("second checkout resolves");
        assert_eq!(again.repo_id, repo.repo_id, "two checkouts of one repository are one repo");
        assert_eq!(table.repos.len(), 1);
        assert_eq!(again.name, "main", "the repository name is its directory name");
        assert_eq!(again.common_dir, repo.common_dir);
        assert_eq!(again.registered_ms, 1000, "the first registration stands");
    }

    #[test]
    fn create_fresh_generation1_at_the_root_path() {
        let s = scratch();
        let (mut table, main, root, repo) = registered(&s);
        let outcome = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000).expect("create");
        assert!(!outcome.reused);
        let record = &outcome.record;
        assert_eq!(record.workspace_id.len(), 24, "24 hex chars, minted once");
        assert!(record.workspace_id.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(record.generation, 1);
        assert_eq!(record.repo_id, repo.repo_id);
        assert_eq!(record.path, root.join("main").join("main").join("alpha").to_string_lossy());
        assert_eq!(record.branch, "topic/alpha");
        assert_eq!(record.created_ms, 3000);
        assert_eq!(record.name, "alpha");
        assert!(Path::new(&record.path).join("file.txt").exists());
        let listed = git::worktree_list(&main).expect("list");
        assert!(listed.iter().any(|e| e.branch.as_deref() == Some("refs/heads/topic/alpha")));
        assert!(table.take_dirty(), "the record write is queued");
    }

    #[test]
    fn path_reuse_new_identity() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let first = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000)
            .expect("first create")
            .record;
        // Remove the record and the worktree, leaving the branch behind.
        table.workspaces.remove(&first.workspace_id);
        git::worktree_remove(&main, Path::new(&first.path)).expect("remove worktree");
        assert!(!Path::new(&first.path).exists());

        let second = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 4000)
            .expect("create again on the same path")
            .record;
        assert_ne!(second.workspace_id, first.workspace_id, "a reused path is a new workspace, never the old identity");
        assert_eq!(second.generation, 1);
        assert_eq!(second.path, first.path);
    }

    #[test]
    fn name_escaping_the_root_is_refused_and_creates_nothing() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let err =
            create_workspace(&mut table, &root, &main, "../evil", "topic/x", "main", 3000).expect_err("escape refused");
        assert_eq!(err.kind, KIND_NAME);
        assert!(!s.0.join("evil").exists(), "nothing was created outside the root");
        assert!(table.workspaces.is_empty());
    }

    #[test]
    fn occupied_path_is_refused_and_left_untouched() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let target = root.join("main").join("main").join("alpha");
        std::fs::create_dir_all(&target).expect("occupy");
        std::fs::write(target.join("sentinel.txt"), "mine\n").expect("sentinel");
        let err = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000)
            .expect_err("occupied path refused");
        assert_eq!(err.kind, KIND_EXISTS);
        assert_eq!(std::fs::read_to_string(target.join("sentinel.txt")).expect("sentinel intact"), "mine\n");
        assert!(table.workspaces.is_empty(), "no record was written");
    }

    #[test]
    fn branch_held_by_a_managed_workspace_is_refused() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000).expect("first");
        let err = create_workspace(&mut table, &root, &main, "beta", "topic/alpha", "main", 3000)
            .expect_err("held branch refused");
        assert_eq!(err.kind, KIND_BRANCH_HELD);
        assert!(err.message.contains("topic/alpha"), "names the branch: {}", err.message);
        assert!(!root.join("main/main/beta").exists(), "the second worktree was never created");
        assert_eq!(table.workspaces.len(), 1);
    }

    #[test]
    fn existing_branch_is_attached_without_reset() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        // Advance a pre-existing branch one commit beyond main.
        git(&main, &["branch", "feature"]);
        let head_before = git::verify_commit(&main, "feature").expect("feature head");
        let main_head = git::verify_commit(&main, "main").expect("main head");
        assert_eq!(head_before, main_head);
        // Put feature ahead through a hand-made worktree, then remove it.
        let ahead = s.0.join("ahead");
        git(&main, &["worktree", "add", ahead.to_str().expect("utf8"), "feature"]);
        std::fs::write(ahead.join("file.txt"), "two\n").expect("advance");
        git(&ahead, &["commit", "-am", "two"]);
        let feature_head = git::verify_commit(&main, "feature").expect("advanced feature");
        assert_ne!(feature_head, main_head);
        git(&main, &["worktree", "remove", ahead.to_str().expect("utf8")]);

        let outcome = create_workspace(&mut table, &root, &main, "alpha", "feature", "main", 3000)
            .expect("attach existing branch");
        assert!(!outcome.reused);
        let at = Path::new(&outcome.record.path);
        assert_eq!(
            std::fs::read_to_string(at.join("file.txt")).expect("advanced content"),
            "two\n",
            "the branch was attached as it stood, not reset to the base"
        );
        assert_eq!(git::verify_commit(at, "HEAD").expect("workspace head"), feature_head);
    }

    #[test]
    fn identical_recreation_reuses_the_record() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let first = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000).expect("first");
        let again =
            create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 4000).expect("identical again");
        assert!(again.reused);
        assert_eq!(again.record.workspace_id, first.record.workspace_id);
        assert_eq!(again.record.generation, 1, "reuse does not bump the generation");
        assert_eq!(table.workspaces.len(), 1);
    }

    #[test]
    fn unregistered_repository_is_refused() {
        let s = scratch();
        let (main, root) = repo(&s.0);
        let mut table = Table::default();
        let err = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000)
            .expect_err("registration required");
        assert_eq!(err.kind, KIND_NOT_REGISTERED);
        assert!(!root.join("main/main/alpha").exists());
    }

    #[test]
    fn unwritable_target_leaves_no_half_created_workspace() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        // The slot the workspace would be created under is a regular file, so
        // the worktree add cannot write its target.
        let slot = root.join("main/main");
        std::fs::create_dir_all(slot.parent().expect("parent")).expect("slot parent");
        std::fs::write(&slot, "not a directory\n").expect("blocker file");
        let err = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000)
            .expect_err("unwritable target refused");
        assert_eq!(err.kind, crate::orchestration::git::KIND_GIT, "the git refusal is typed: {}", err.message);
        assert!(table.workspaces.is_empty(), "no record for a workspace that does not exist");
        assert_eq!(std::fs::read_to_string(&slot).expect("blocker intact"), "not a directory\n");
        let listed = git::worktree_list(&main).expect("list");
        assert!(
            !listed.iter().any(|e| e.path.to_string_lossy().contains("alpha")),
            "no half-created worktree is registered"
        );
        assert!(!git::branch_exists(&main, "topic/alpha"), "the branch was not left behind either");
    }

    #[test]
    fn generation_rises_on_a_metadata_change() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let record =
            create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000).expect("create").record;
        assert_eq!(table.bump_generation(&record.workspace_id).expect("bump"), 2);
        assert_eq!(table.workspaces[&record.workspace_id].generation, 2);
        assert_eq!(table.bump_generation(&record.workspace_id).expect("bump again"), 3);
    }

    #[test]
    fn unknown_base_ref_is_refused_before_any_creation() {
        let s = scratch();
        let (mut table, main, root, _repo) = registered(&s);
        let err = create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "no-such-ref", 3000)
            .expect_err("base must exist");
        assert_eq!(err.kind, crate::orchestration::git::KIND_GIT);
        assert!(!root.join("main/main/alpha").exists());
        assert!(table.workspaces.is_empty());
    }
}
