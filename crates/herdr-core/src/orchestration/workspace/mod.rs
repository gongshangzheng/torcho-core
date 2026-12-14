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
pub const KIND_BARE: &str = "bare_repository";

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
        if git::is_bare(checkout)? {
            return Err(err(
                KIND_BARE,
                format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
                "register a working checkout of the repository instead: merging and editing both need files on disk"
                    .into(),
            ));
        }
        let common = git::common_dir(checkout)?;
        if let Some(existing) = self.repo_by_common_dir(&common) {
            return Ok(existing);
        }
        // The remote identity distinguishes a fork that shares a directory
        // spelling; the common directory stays the identity either way. It is
        // read here but not stored: no decision in this child needs it.
        let _remote = git::remote_identity(checkout);
        let repo_id = mint_id();
        let name = self.slot_name(&common, &repo_id)?;
        let record =
            RepoRecord { repo_id, name, common_dir: common.to_string_lossy().into_owned(), registered_ms: now_ms };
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

/// The repository's root-slot name: the parent of its `.git` directory, or
/// the common directory's own last component.
///
/// Two different repositories can compute the same slot name (two working
/// trees both named `release/` in different parent directories). That
/// collision is made
/// explicit, never silent: the later registration keeps its record but its
/// slot name gains a short suffix derived from its repo_id, recorded in the
/// stored name itself, so every repository keeps a unique slot. A computed
/// name that is empty or `.` refuses, naming the common directory.
fn slot_name_for(common: &Path) -> Result<String, RpcError> {
    let name = |path: &Path| path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let base = if common.file_name().is_some_and(|n| n == ".git") {
        name(common.parent().unwrap_or(common))
    } else {
        name(common)
    };
    if base.is_empty() || base == "." {
        return Err(err(
            KIND_NAME,
            format!("no usable slot name for common directory {}", common.display()),
            "register the repository from a named checkout directory".into(),
        ));
    }
    Ok(base)
}

impl Table {
    fn slot_name(&self, common: &Path, repo_id: &str) -> Result<String, RpcError> {
        let base = slot_name_for(common)?;
        let common_text = common.to_string_lossy();
        let taken =
            |candidate: &str| self.repos.values().any(|repo| repo.name == candidate && repo.common_dir != common_text);
        if !taken(&base) {
            return Ok(base);
        }
        let mut suffix_len = 4;
        loop {
            let candidate = format!("{base}-{}", &repo_id[..suffix_len.min(repo_id.len())]);
            if !taken(&candidate) {
                return Ok(candidate);
            }
            suffix_len += 2;
            if suffix_len > repo_id.len() {
                return Err(err(
                    KIND_NAME,
                    format!("every slot name for {} is taken", common.display()),
                    "rename the checkout directory, then register it again".into(),
                ));
            }
        }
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

mod merge;
mod preflight;
#[cfg(test)]
mod tests;

pub use merge::{KIND_MERGE_CONFLICT, KIND_MERGE_TARGET, MergeLocks, MergeOutcome, merge_workspace};
pub use preflight::{PreflightItem, PreflightReport, preflight};

/// Removes a workspace: worktree, branch and record, in that order.
///
/// The six-item preflight runs inside this same operation and any blocked
/// item refuses here, changing nothing — there is no force path around the
/// lease or the barrier. The branch is deleted with `git branch -d` (never
/// `-D`) only because a passing preflight proved it merged. The only other
/// worktree removal in this child is the rollback inside
/// [`create_workspace`], which removes only the tree it just created.
pub fn remove_workspace(
    table: &mut Table,
    leases: &crate::orchestration::leases::Table,
    barrier_path: &Path,
    workspace_id: &str,
    target: &str,
    exclude_pids: &[u32],
) -> Result<WorkspaceRecord, RpcError> {
    let record = table.workspaces.get(workspace_id).cloned().ok_or_else(|| {
        err(
            KIND_NOT_FOUND,
            format!("no workspace {workspace_id}"),
            "run `torcho workspace ls` to see registered workspaces".into(),
        )
    })?;
    let report = preflight(table, leases, barrier_path, workspace_id, target, exclude_pids)?;
    if let Some(refusal) = report.refusal() {
        return Err(refusal);
    }

    // Git commands run from the main worktree, derived from the common
    // directory through git itself (first worktree-list entry), never from
    // inside the tree being removed and never reconstructed from the
    // common directory's parent.
    let main_checkout = git::main_worktree(Path::new(&record.common_dir))?;
    let ws_path = Path::new(&record.path);
    git::worktree_remove(&main_checkout, ws_path)?;
    if let Err(e) = git::branch_delete_merged(&main_checkout, &record.branch) {
        return Err(err(
            git::KIND_GIT,
            format!(
                "worktree {} was removed but branch {} could not be deleted: {}; the record stays",
                record.path, record.branch, e.message
            ),
            format!("delete it by hand once merged: `git -C {} branch -d {}`", main_checkout.display(), record.branch),
        ));
    }
    table.workspaces.remove(workspace_id);
    table.mark_dirty();
    Ok(record)
}
