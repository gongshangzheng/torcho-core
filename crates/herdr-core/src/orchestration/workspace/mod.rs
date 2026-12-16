//! Workspace records: registered repositories and the managed worktrees under
//! the single root. Identity is `workspace_id` and `generation`, never a path.

use crate::orchestration::git;
use crate::orchestration::types::{RepoRecord, WorkspaceFile, WorkspaceRecord};
use crate::rpc::RpcError;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

pub const FILE: &str = "workspaces.json";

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
    pub creating_workspaces: BTreeSet<String>,
    pub removing_workspaces: BTreeSet<String>,
    pub reserving_workspaces: BTreeSet<String>,
    /// Set when `workspaces.json` could not be read or parsed. Kept intact on
    /// disk; mutations refuse with `unavailable` and `save_dirty` never overwrites.
    pub unreadable: Option<String>,
    dirty: AtomicBool,
}

impl Table {
    /// Never fails: a missing file is an empty table; an unreadable or corrupt
    /// file is remembered in `unreadable` without renaming or overwriting it.
    pub fn load(path: &Path) -> Table {
        let (repos, workspaces, unreadable) = match std::fs::read(path) {
            Ok(bytes) => match serde_json::from_slice::<WorkspaceFile>(&bytes) {
                Ok(file) => (file.repos, file.workspaces, None),
                Err(e) => (Default::default(), Default::default(), Some(format!("{}: {e}", path.display()))),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Default::default(), Default::default(), None),
            Err(e) => (Default::default(), Default::default(), Some(format!("{}: {e}", path.display()))),
        };
        Table { repos, workspaces, unreadable, ..Default::default() }
    }

    pub fn ensure_readable(&self) -> Result<(), RpcError> {
        if let Some(why) = &self.unreadable {
            return Err(err(
                "unavailable",
                format!("workspace records cannot be read: {why}"),
                "inspect workspaces.json and `torcho doctor` before retrying".into(),
            ));
        }
        Ok(())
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
    pub async fn repo_for(&self, checkout: &Path) -> Result<RepoRecord, RpcError> {
        let common = git::common_dir(checkout).await?;
        self.repo_by_common_dir(&common).ok_or_else(|| {
            err(
                KIND_NOT_REGISTERED,
                format!("no repository registered for common directory {}", common.display()),
                "register it first: `torcho workspace create` resolves the repository before creating".into(),
            )
        })
    }

    pub fn repo_by_common_dir(&self, common: &Path) -> Option<RepoRecord> {
        let common = canonical_or_self(common);
        self.repos.values().find(|repo| canonical_or_self(Path::new(&repo.common_dir)) == common).cloned()
    }

    /// Pure in-memory repository registration from a pre-resolved `common_dir`.
    /// Must only be called with a verified non-bare repository common directory.
    pub fn register_repository_with_common_dir(&mut self, common: &Path, now_ms: u64) -> Result<RepoRecord, RpcError> {
        self.ensure_readable()?;
        let common = canonical_or_self(common);
        if let Some(existing) = self.repo_by_common_dir(&common) {
            return Ok(existing);
        }
        let repo_id = mint_id();
        let name = self.slot_name(&common, &repo_id)?;
        let record =
            RepoRecord { repo_id, name, common_dir: common.to_string_lossy().into_owned(), registered_ms: now_ms };
        self.repos.insert(record.repo_id.clone(), record.clone());
        self.mark_dirty();
        Ok(record)
    }

    /// Records a repository by the common directory a checkout resolves to.
    /// Registering a second checkout of the same repository returns the
    /// existing record unchanged.
    pub async fn register_repository(&mut self, checkout: &Path, now_ms: u64) -> Result<RepoRecord, RpcError> {
        if git::is_bare(checkout).await? {
            return Err(err(
                KIND_BARE,
                format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
                "register a working checkout of the repository instead: merging and editing both need files on disk"
                    .into(),
            ));
        }
        let common = git::common_dir(checkout).await?;
        let _remote = git::remote_identity(checkout).await;
        self.register_repository_with_common_dir(&common, now_ms)
    }

    /// Raises a workspace record's generation after a metadata change.
    pub fn bump_generation(&mut self, workspace_id: &str) -> Result<u64, RpcError> {
        self.ensure_readable()?;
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
        let common = canonical_or_self(common);
        let taken = |candidate: &str| {
            self.repos
                .values()
                .any(|repo| repo.name == candidate && canonical_or_self(Path::new(&repo.common_dir)) != common)
        };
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

fn validate_single_segment(label: &str, value: &str) -> Result<(), RpcError> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.contains('/')
        || value.contains('\\')
        || value.contains('\0')
        || Path::new(value).components().count() != 1
    {
        return Err(err(
            KIND_NAME,
            format!("{label} {value:?} is not a single directory name"),
            "choose one directory name, for example `torcho workspace create <name> --branch <branch>`".into(),
        ));
    }
    Ok(())
}

/// Canonicalizes `path` when it exists so symlink spellings (for example
/// macOS `/var/tmp` versus `/private/var/tmp`) compare equal; falls back to
/// the path itself when it does not resolve, keeping distinct paths distinct.
pub fn canonical_or_self(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Canonicalizes `path` by resolving its deepest existing ancestor and
/// re-attaching any not-yet-created trailing segments (rejecting `..`).
pub fn canonicalize_with_ancestor(path: &Path) -> Result<PathBuf, RpcError> {
    if path.to_string_lossy().contains('\0') {
        return Err(err(
            KIND_NAME,
            format!("path {} must not contain NUL", path.display()),
            "use a path under an existing directory".into(),
        ));
    }
    let mut missing = Vec::new();
    let mut cursor = path;
    loop {
        if cursor.exists() {
            let mut base = cursor.canonicalize().map_err(|e| {
                err(
                    KIND_NAME,
                    format!("cannot resolve {}: {e}", cursor.display()),
                    "check that the path and its parent directories are accessible".into(),
                )
            })?;
            for seg in missing.into_iter().rev() {
                base.push(seg);
            }
            return Ok(base);
        }
        let Some(name) = cursor.file_name() else {
            return Err(err(
                KIND_NAME,
                format!("path {} has no existing ancestor", path.display()),
                "use an absolute path under an existing directory".into(),
            ));
        };
        if name == ".." {
            return Err(err(
                KIND_NAME,
                format!("path {} must not contain parent-directory segments", path.display()),
                "use a direct path inside worktree_root".into(),
            ));
        }
        missing.push(name.to_os_string());
        cursor = cursor.parent().ok_or_else(|| {
            err(
                KIND_NAME,
                format!("path {} has no existing ancestor", path.display()),
                "use an absolute path under an existing directory".into(),
            )
        })?;
    }
}

/// Validates that `requested_root` canonicalizes inside `configured_root` (or equals it).
pub fn validate_root_containment(configured_root: &Path, requested_root: &Path) -> Result<PathBuf, RpcError> {
    if !requested_root.is_absolute() {
        return Err(err(
            KIND_NAME,
            format!("workspace root {} must be an absolute path", requested_root.display()),
            "provide an absolute path inside worktree_root or omit --root".into(),
        ));
    }
    if requested_root.components().any(|c| matches!(c, std::path::Component::ParentDir)) {
        return Err(err(
            KIND_NAME,
            format!("workspace root {} must not contain '..'", requested_root.display()),
            "provide a direct path inside worktree_root".into(),
        ));
    }
    let canonical_configured = canonicalize_with_ancestor(configured_root)?;
    let canonical_requested = canonicalize_with_ancestor(requested_root)?;
    if !canonical_requested.starts_with(&canonical_configured) {
        return Err(err(
            KIND_NAME,
            format!(
                "workspace root {} is outside configured worktree_root {}",
                requested_root.display(),
                configured_root.display()
            ),
            "choose a root inside worktree_root or omit --root".into(),
        ));
    }
    Ok(canonical_requested)
}

/// The managed path for a workspace name inside a repository's root slot.
pub fn workspace_path(root: &Path, repo_name: &str, name: &str) -> Result<PathBuf, RpcError> {
    validate_single_segment("repository slot name", repo_name)?;
    validate_single_segment("workspace name", name)?;
    if root.to_string_lossy().contains('\0') {
        return Err(err(
            KIND_NAME,
            format!("workspace root {} must not contain NUL", root.display()),
            "provide a path inside worktree_root".into(),
        ));
    }
    if root.components().any(|c| matches!(c, std::path::Component::ParentDir)) {
        return Err(err(
            KIND_NAME,
            format!("workspace root {} must not contain '..'", root.display()),
            "provide a direct path inside worktree_root".into(),
        ));
    }
    let target = root.join(repo_name).join(repo_name).join(name);
    if !target.starts_with(root) {
        return Err(err(
            KIND_NAME,
            format!("workspace path {} escapes root {}", target.display(), root.display()),
            "choose a single-segment workspace name".into(),
        ));
    }
    Ok(target)
}

/// What a creation produced: a fresh record, or the identical record that was
/// already there (same path, branch and repository), reported as reused.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateOutcome {
    pub record: WorkspaceRecord,
    pub reused: bool,
}

/// Phase 1 outcome of [`prepare_create`].
pub enum CreatePlan {
    Reused(WorkspaceRecord),
    Create { target: PathBuf, target_text: String },
}

/// Phase 1 (under `Core.state`): validate inputs, check reservations and
/// existing workspace/branch conflicts without touching disk or git.
pub fn prepare_create(
    table: &Table,
    root: &Path,
    repo: &RepoRecord,
    name: &str,
    branch: &str,
    base: &str,
) -> Result<CreatePlan, RpcError> {
    table.ensure_readable()?;
    if branch.is_empty() || base.is_empty() {
        return Err(err(
            KIND_NAME,
            format!("branch {branch:?} and base {base:?} must both be named"),
            "name both: `torcho workspace create <name> --branch <branch> --base <ref>`".into(),
        ));
    }
    let target = workspace_path(root, &repo.name, name)?;
    let target_text = target.to_string_lossy().into_owned();

    if table.creating_workspaces.contains(&target_text) {
        return Err(err(
            KIND_EXISTS,
            format!("workspace creation at {} is already in progress", target.display()),
            "wait for the in-flight creation to finish, then retry".into(),
        ));
    }
    if let Some(existing) = table.workspaces.values().find(|w| w.path == target_text) {
        if existing.repo_id == repo.repo_id && existing.branch == branch {
            return Ok(CreatePlan::Reused(existing.clone()));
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
    if let Some(held) = table.workspaces.values().find(|w| w.repo_id == repo.repo_id && w.branch == branch) {
        return Err(err(
            KIND_BRANCH_HELD,
            format!("branch {branch} is already held by workspace {} at {}", held.workspace_id, held.path),
            format!("run `torcho workspace ls` and work in {}, or choose another branch", held.path),
        ));
    }
    Ok(CreatePlan::Create { target, target_text })
}

/// Phase 2 (outside `Core.state`): create the git worktree on disk and verify
/// it appears in `git worktree list`. Rolls back the created tree on failure.
pub async fn create_worktree_git(
    checkout: &Path,
    target: &Path,
    branch: &str,
    base: &str,
) -> Result<PathBuf, RpcError> {
    if target.symlink_metadata().is_ok() {
        return Err(err(
            KIND_EXISTS,
            format!("{} already exists and is not a managed workspace; it will not be adopted", target.display()),
            format!("inspect `ls {}` yourself, then remove it or choose another name", target.display()),
        ));
    }
    git::verify_commit(checkout, base).await?;
    let branch_existed = git::branch_exists(checkout, branch).await;
    if branch_existed {
        git::worktree_add_existing_branch(checkout, target, branch).await?;
    } else if let Err(e) = git::worktree_add_new_branch(checkout, target, branch, base).await {
        if git::branch_exists(checkout, branch).await {
            let _ = git::branch_delete(checkout, branch).await;
        }
        return Err(e);
    }

    let cleanup = |cause: RpcError| async move {
        match git::worktree_remove(checkout, target).await {
            Ok(()) => cause,
            Err(remove) => err(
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
            ),
        }
    };
    let listed = match git::worktree_list(checkout).await {
        Ok(listed) => listed,
        Err(e) => return Err(cleanup(e).await),
    };
    let canonical_target = target.canonicalize().unwrap_or_else(|_| target.to_path_buf());
    let verified = listed.iter().any(|entry| {
        entry.path.canonicalize().unwrap_or_else(|_| entry.path.clone()) == canonical_target
            && entry.branch.as_deref() == Some(format!("refs/heads/{branch}").as_str())
    });
    if !verified {
        return Err(cleanup(err(
            KIND_MISMATCH,
            format!("worktree at {} is not registered on branch {branch}", target.display()),
            format!(
                "inspect `git -C {} worktree list --porcelain`, then run `torcho workspace ls`",
                checkout.display()
            ),
        ))
        .await);
    }
    git::common_dir(checkout).await
}

/// Phase 4 rollback (outside `Core.state`): remove an orphaned worktree when
/// Phase 3 rejects after git already added it.
pub async fn rollback_worktree_git(checkout: &Path, target: &Path) {
    let _ = git::worktree_remove(checkout, target).await;
}

/// Phase 3 (under `Core.state`): re-check conflicts and commit the new
/// `WorkspaceRecord` in memory.
pub fn commit_create(
    table: &mut Table,
    repo: &RepoRecord,
    target_text: String,
    name: &str,
    branch: &str,
    common: &Path,
    now_ms: u64,
) -> Result<CreateOutcome, RpcError> {
    table.ensure_readable()?;
    if let Some(existing) = table.workspaces.values().find(|w| w.path == target_text) {
        return Err(err(
            KIND_EXISTS,
            format!("path {target_text} is already workspace {} on branch {}", existing.workspace_id, existing.branch),
            "run `torcho workspace ls` to see it, or choose another name".into(),
        ));
    }
    if let Some(held) = table.workspaces.values().find(|w| w.repo_id == repo.repo_id && w.branch == branch) {
        return Err(err(
            KIND_BRANCH_HELD,
            format!("branch {branch} is already held by workspace {} at {}", held.workspace_id, held.path),
            format!("run `torcho workspace ls` and work in {}, or choose another branch", held.path),
        ));
    }
    let record = WorkspaceRecord {
        workspace_id: mint_id(),
        generation: 1,
        repo_id: repo.repo_id.clone(),
        path: target_text,
        branch: branch.to_string(),
        created_ms: now_ms,
        common_dir: canonical_or_self(common).to_string_lossy().into_owned(),
        name: name.to_string(),
    };
    table.workspaces.insert(record.workspace_id.clone(), record.clone());
    table.mark_dirty();
    Ok(CreateOutcome { record, reused: false })
}

/// Creates a managed worktree for `branch` from `base` and writes its record.
pub async fn create_workspace(
    table: &mut Table,
    root: &Path,
    checkout: &Path,
    name: &str,
    branch: &str,
    base: &str,
    now_ms: u64,
) -> Result<CreateOutcome, RpcError> {
    let repo = table.repo_for(checkout).await?;
    let (target, target_text) = match prepare_create(table, root, &repo, name, branch, base)? {
        CreatePlan::Reused(record) => return Ok(CreateOutcome { record, reused: true }),
        CreatePlan::Create { target, target_text } => (target, target_text),
    };
    let common = create_worktree_git(checkout, &target, branch, base).await?;
    commit_create(table, &repo, target_text, name, branch, &common, now_ms)
}

mod merge;
mod preflight;
#[cfg(test)]
mod tests;

pub use merge::{KIND_MERGE_CONFLICT, KIND_MERGE_TARGET, MergeLocks, MergeOutcome, merge_workspace};
pub use preflight::{PreflightItem, PreflightReport, preflight, preflight_facts};

/// Phase 2 (outside `Core.state`): remove the git worktree and merged branch.
pub async fn remove_worktree_git(record: &WorkspaceRecord) -> Result<(), RpcError> {
    let main_checkout = git::main_worktree(Path::new(&record.common_dir)).await?;
    let ws_path = Path::new(&record.path);
    git::worktree_remove(&main_checkout, ws_path).await?;
    if let Err(e) = git::branch_delete_merged(&main_checkout, &record.branch).await {
        return Err(err(
            git::KIND_GIT,
            format!(
                "worktree {} was removed but branch {} could not be deleted: {}; the record stays",
                record.path, record.branch, e.message
            ),
            format!("delete it by hand once merged: `git -C {} branch -d {}`", main_checkout.display(), record.branch),
        ));
    }
    Ok(())
}

/// Removes a workspace: worktree, branch and record, in that order.
pub async fn remove_workspace(
    table: &mut Table,
    leases: &crate::orchestration::leases::Table,
    barrier_path: &Path,
    workspace_id: &str,
    target: &str,
    exclude_pids: &[u32],
) -> Result<WorkspaceRecord, RpcError> {
    table.ensure_readable()?;
    let record = table.workspaces.get(workspace_id).cloned().ok_or_else(|| {
        err(
            KIND_NOT_FOUND,
            format!("no workspace {workspace_id}"),
            "run `torcho workspace ls` to see registered workspaces".into(),
        )
    })?;
    let report = preflight_facts(&record, leases, barrier_path, target, exclude_pids).await?;
    if let Some(refusal) = report.refusal() {
        return Err(refusal);
    }
    remove_worktree_git(&record).await?;
    table.workspaces.remove(workspace_id);
    table.mark_dirty();
    Ok(record)
}
