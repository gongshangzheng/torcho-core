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

/// One preflight item: its name, whether it blocks, and the fact it read.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightItem {
    pub name: &'static str,
    pub kind: &'static str,
    pub hint: String,
    pub blocked: bool,
    pub fact: String,
}

/// The outcome of one [`preflight`] pass: every item, in contract order.
#[derive(Clone, Debug, PartialEq)]
pub struct PreflightReport {
    pub workspace_id: String,
    pub items: Vec<PreflightItem>,
}

impl PreflightReport {
    pub fn passed(&self) -> bool {
        self.items.iter().all(|item| !item.blocked)
    }

    pub fn first_blocked(&self) -> Option<&PreflightItem> {
        self.items.iter().find(|item| item.blocked)
    }

    /// The typed refusal for the first blocked item, when there is one.
    pub fn refusal(&self) -> Option<RpcError> {
        self.first_blocked().map(|item| {
            err(
                item.kind,
                format!("preflight item {} blocked for workspace {}: {}", item.name, self.workspace_id, item.fact),
                item.hint.clone(),
            )
        })
    }
}

fn item(name: &'static str, kind: &'static str, hint: String, fact: Result<String, RpcError>) -> PreflightItem {
    match fact {
        Ok(text) => PreflightItem { name, kind, hint, blocked: false, fact: text },
        Err(e) => PreflightItem { name, kind, hint, blocked: true, fact: e.message },
    }
}

/// Runs the six-item preflight over one workspace and reports each item's
/// fact. The barrier is evaluated first and refuses the whole preflight
/// outright. Every other item that cannot be evaluated reports blocked with
/// the error it saw; an unevaluated item never passes.
pub fn preflight(
    table: &Table,
    leases: &crate::orchestration::leases::Table,
    barrier_path: &Path,
    workspace_id: &str,
    target: &str,
    exclude_pids: &[u32],
) -> Result<PreflightReport, RpcError> {
    let record = table.workspaces.get(workspace_id).ok_or_else(|| {
        err(
            KIND_NOT_FOUND,
            format!("no workspace {workspace_id}"),
            "run `torcho workspace ls` to see registered workspaces".into(),
        )
    })?;
    if barrier_path.exists() {
        return Err(crate::orchestration::barrier::barrier_error(barrier_path, "workspace preflight"));
    }
    let path = Path::new(&record.path);

    let dirty_hint = "commit or stash the changes, then run `torcho workspace preflight` again".to_string();
    let uncommitted = item(
        "uncommitted",
        "workspace_dirty",
        dirty_hint.clone(),
        git::status_porcelain(path).and_then(|text| {
            if text.trim().is_empty() {
                Ok(format!("git status --porcelain is empty in {}", path.display()))
            } else {
                let paths: Vec<&str> = text.lines().map(|line| line.trim()).filter(|line| !line.is_empty()).collect();
                Err(err(
                    "workspace_dirty",
                    format!("uncommitted changes in {}: {}", path.display(), paths.join(", ")),
                    dirty_hint.clone(),
                ))
            }
        }),
    );

    let range = format!("{target}..{}", record.branch);
    let unmerged_hint = format!("merge the branch first: `torcho workspace merge {} --into {target}`", record.name);
    let unmerged = item(
        "unmerged",
        "workspace_unmerged",
        unmerged_hint.clone(),
        git::rev_list_count(path, &range).and_then(|count| {
            if count == 0 {
                Ok(format!("0 commits in {} are not in {target}", record.branch))
            } else {
                Err(err(
                    "workspace_unmerged",
                    format!("{count} commit(s) in {} are not in {target}", record.branch),
                    unmerged_hint.clone(),
                ))
            }
        }),
    );

    let lock_hint = "remove the stale lock file, then run `torcho workspace preflight` again".to_string();
    let locks = item(
        "git lock",
        "workspace_locked",
        lock_hint.clone(),
        git_lock_fact(path).and_then(|locks| {
            if locks.is_empty() {
                Ok("no .lock entries in the shared git directory".into())
            } else {
                Err(err(
                    "workspace_locked",
                    format!("git lock file(s) present: {}", locks.join(", ")),
                    lock_hint.clone(),
                ))
            }
        }),
    );

    let occupancy_hint = "stop the named process, then run `torcho workspace preflight` again".to_string();
    let occ_fact = match crate::orchestration::occupancy::scan(path, exclude_pids) {
        crate::orchestration::occupancy::Scan::Clear => {
            Ok(format!("no process working directory inside {}", path.display()))
        }
        crate::orchestration::occupancy::Scan::Occupied(pids) => Err(err(
            "workspace_occupied",
            format!(
                "process(es) {} work inside {}",
                pids.iter().map(u32::to_string).collect::<Vec<_>>().join(", "),
                path.display()
            ),
            occupancy_hint.clone(),
        )),
        crate::orchestration::occupancy::Scan::Blocked(message) => {
            Err(err("workspace_occupied", message, occupancy_hint.clone()))
        }
    };
    let occupancy = item("occupancy", "workspace_occupied", occupancy_hint, occ_fact);

    let lease_hint =
        "release it first: `torcho lease release` with the owner's capability or a discretionary reason".to_string();
    let lease_fact = if let Some(unreadable) = &leases.unreadable {
        Err(err("lease_held", format!("the lease table cannot be read: {unreadable}"), lease_hint.clone()))
    } else {
        match leases.leases.values().find(|lease| {
            lease.workspace_id == workspace_id
                && lease.mode == crate::orchestration::types::LeaseMode::Write
                && lease.verification != crate::orchestration::types::Verification::Stale
        }) {
            Some(held) => Err(err(
                "lease_held",
                format!("write lease {} held by terminal {} ({:?})", held.lease_id, held.terminal, held.verification),
                lease_hint.clone(),
            )),
            None => Ok(format!("no active write lease for workspace {workspace_id}")),
        }
    };
    let lease = item("lease", "lease_held", lease_hint, lease_fact);

    let barrier = PreflightItem {
        name: "barrier",
        kind: "recovery_required",
        hint: "a person must inspect the audit log beside it, then run `torcho lease clear-barrier --reason ...`"
            .into(),
        blocked: false,
        fact: format!("no recovery barrier at {}", barrier_path.display()),
    };

    Ok(PreflightReport {
        workspace_id: workspace_id.to_string(),
        items: vec![uncommitted, unmerged, locks, occupancy, lease, barrier],
    })
}

/// The `.git/*.lock` entry names in the checkout's shared git directory.
fn git_lock_fact(path: &Path) -> Result<Vec<String>, RpcError> {
    let common = git::common_dir(path)?;
    let mut locks = Vec::new();
    let entries = std::fs::read_dir(&common).map_err(|e| {
        err(
            "workspace_locked",
            format!("cannot list {}: {e}", common.display()),
            "inspect the directory, then run `torcho workspace preflight` again".into(),
        )
    })?;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".lock") {
            locks.push(format!("{}/{}", common.display(), name));
        }
    }
    locks.sort();
    Ok(locks)
}

/// Per-repository merge serialization: one lock per repository, taken around
/// the whole merge sequence and never while the state lock is held. Merges
/// of different repositories hold different locks and may overlap.
#[derive(Default)]
pub struct MergeLocks {
    locks: std::sync::Mutex<BTreeMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
}

impl MergeLocks {
    pub fn new() -> MergeLocks {
        MergeLocks::default()
    }

    fn lock_for(&self, repo_id: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.locks.lock().expect("merge lock map");
        locks.entry(repo_id.to_string()).or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(()))).clone()
    }

    async fn acquire(&self, repo_id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_for(repo_id).lock_owned().await
    }
}

pub const KIND_MERGE_TARGET: &str = "merge_target_mismatch";
pub const KIND_MERGE_CONFLICT: &str = "merge_conflict";

/// What a completed merge produced.
#[derive(Clone, Debug, PartialEq)]
pub struct MergeOutcome {
    pub workspace_id: String,
    pub head_before: String,
    pub head_after: String,
    pub fast_forward: bool,
    pub generation: u64,
}

/// Merges a workspace branch into the main checkout, serialized per
/// repository.
///
/// The sequence runs without the state lock: take the repository lock, read
/// the main checkout's current branch and refuse when it is not the expected
/// target, verify the workspace checkout's head is the branch head the
/// record names, then merge. A conflict aborts the merge, leaving the main
/// checkout exactly as before, and refuses naming the conflicted paths. Only
/// after a successful merge does `bump` run (under the caller's state lock)
/// to raise the record's generation and queue its write. `hook` observes
/// the critical section: called with `"enter"` after the repository lock is
/// taken and `"leave"` before it is released, with the workspace id.
pub async fn merge_workspace<F>(
    locks: &MergeLocks,
    record: &WorkspaceRecord,
    main_checkout: &Path,
    target_branch: Option<&str>,
    hook: &(dyn Fn(&str, &str) + Send + Sync),
    bump: F,
) -> Result<MergeOutcome, RpcError>
where
    F: FnOnce(&str) -> Result<u64, RpcError>,
{
    let _guard = locks.acquire(&record.repo_id).await;
    hook("enter", &record.workspace_id);
    let result = merge_locked(record, main_checkout, target_branch, bump);
    hook("leave", &record.workspace_id);
    result
}

fn merge_locked<F>(
    record: &WorkspaceRecord,
    main_checkout: &Path,
    target_branch: Option<&str>,
    bump: F,
) -> Result<MergeOutcome, RpcError>
where
    F: FnOnce(&str) -> Result<u64, RpcError>,
{
    let current = git::current_branch(main_checkout)?;
    let target = match target_branch {
        Some(expected) => {
            if current != expected {
                return Err(err(
                    KIND_MERGE_TARGET,
                    format!("main checkout is on branch {current:?}, not the expected target {expected:?}"),
                    format!(
                        "switch it yourself: `git -C {} switch {expected}`, then merge again",
                        main_checkout.display()
                    ),
                ));
            }
            expected.to_string()
        }
        None => {
            if current.is_empty() {
                return Err(err(
                    KIND_MERGE_TARGET,
                    format!("main checkout at {} is detached; no target branch can be named", main_checkout.display()),
                    "switch the main checkout to the target branch, then merge again".to_string(),
                ));
            }
            current
        }
    };

    // The workspace checkout's head must be the head of the branch the
    // record names; anything else means the record no longer describes the
    // checkout, and merging on that basis would move the wrong commits.
    let ws_path = Path::new(&record.path);
    let ws_head = git::verify_commit(ws_path, "HEAD")?;
    let branch_head = git::verify_commit(main_checkout, &format!("refs/heads/{}", record.branch))?;
    if ws_head != branch_head {
        return Err(err(
            KIND_MISMATCH,
            format!(
                "workspace {} HEAD {ws_head} is not branch {} head {branch_head}",
                record.workspace_id, record.branch
            ),
            format!("inspect `git -C {} status`, then run `torcho workspace ls`", record.path),
        ));
    }

    let head_before = git::verify_commit(main_checkout, "HEAD")?;
    let fast_forward_possible = git::is_ancestor(main_checkout, &head_before, &branch_head);
    if let Err(merge_err) = git::merge_no_edit(main_checkout, &record.branch) {
        let conflicts = git::unmerged_paths(main_checkout).unwrap_or_default();
        let _ = git::merge_abort(main_checkout);
        if !conflicts.is_empty() {
            return Err(err(
                KIND_MERGE_CONFLICT,
                format!("merging {} into {target} conflicts in: {}", record.branch, conflicts.join(", ")),
                "a person resolves it in the main checkout; nothing was merged or changed there".into(),
            ));
        }
        return Err(merge_err);
    }
    let head_after = git::verify_commit(main_checkout, "HEAD")?;
    let generation = bump(&record.workspace_id)?;
    Ok(MergeOutcome {
        workspace_id: record.workspace_id.clone(),
        head_before,
        head_after,
        fast_forward: fast_forward_possible,
        generation,
    })
}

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

    #[test]
    fn slot_name_refuses_an_unusable_name() {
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

    #[test]
    fn name_collision_gets_a_suffixed_slot_and_distinct_workspaces() {
        let s = scratch();
        // Two different working trees, both named `release`, in different
        // parent directories: both compute the slot name `release`.
        let first_dir = working_repo(&s.0.join("a/release"));
        let second_dir = working_repo(&s.0.join("b/release"));

        let root = s.0.join("root");
        let mut table = Table::default();
        let first = table.register_repository(&first_dir, 1000).expect("register first");
        assert_eq!(first.name, "release");
        let second = table.register_repository(&second_dir, 2000).expect("register second");
        assert_ne!(second.repo_id, first.repo_id, "different repositories");
        assert_ne!(second.name, first.name, "the collision is explicit in the stored slot name");
        assert!(second.name.starts_with("release-"), "suffixed slot name: {}", second.name);
        assert_eq!(&second.name["release-".len()..], &second.repo_id[..4], "the suffix derives from the repo_id");

        let one = create_workspace(&mut table, &root, &first_dir, "alpha", "topic/alpha", "main", 3000)
            .expect("workspace in first")
            .record;
        let two = create_workspace(&mut table, &root, &second_dir, "beta", "topic/beta", "main", 3000)
            .expect("workspace in second")
            .record;
        assert_ne!(one.path, two.path, "distinct slots, distinct workspaces");
        assert!(Path::new(&one.path).starts_with(root.join("release/release")));
        assert!(Path::new(&two.path).starts_with(root.join(&second.name).join(&second.name)));
        assert!(Path::new(&one.path).join("file.txt").exists());
        assert!(Path::new(&two.path).join("file.txt").exists());
    }

    #[test]
    fn bare_repository_registration_is_refused() {
        let s = scratch();
        let working = working_repo(&s.0.join("release"));
        let bare = s.0.join("release.git");
        let out = Command::new("git").arg("clone").arg("--bare").arg(&working).arg(&bare).output().expect("clone bare");
        assert!(out.status.success(), "clone --bare failed: {}", String::from_utf8_lossy(&out.stderr));

        let mut table = Table::default();
        let err = table.register_repository(&bare, 1000).expect_err("bare repositories are refused");
        assert_eq!(err.kind, KIND_BARE);
        assert!(err.message.contains("bare"), "names the refusal: {}", err.message);
        assert!(err.message.contains(bare.to_string_lossy().as_ref() as &str), "names the path: {}", err.message);
        assert!(table.repos.is_empty(), "nothing was registered");
    }

    #[test]
    fn main_worktree_derivation_agrees_for_checkout_and_linked_worktree() {
        let s = scratch();
        let (main, _root) = repo(&s.0);
        let expected = main.canonicalize().expect("main canonical");
        let from_main = git::main_worktree(&git::common_dir(&main).expect("common")).expect("derive from main");
        assert_eq!(from_main.canonicalize().expect("derived canonical"), expected);

        let linked = s.0.join("linked");
        git(&main, &["worktree", "add", "-b", "side", linked.to_str().expect("utf8")]);
        let from_linked =
            git::main_worktree(&git::common_dir(&linked).expect("common via linked")).expect("derive via linked");
        assert_eq!(
            from_linked.canonicalize().expect("derived canonical"),
            expected,
            "a linked worktree resolves to the same main worktree"
        );
    }

    fn preflight_setup(s: &Scratch) -> (Table, PathBuf, WorkspaceRecord) {
        let (mut table, main, root, _repo) = registered(s);
        let record =
            create_workspace(&mut table, &root, &main, "alpha", "topic/alpha", "main", 3000).expect("create").record;
        (table, main, record)
    }

    fn item<'a>(report: &'a PreflightReport, name: &str) -> &'a PreflightItem {
        report.items.iter().find(|i| i.name == name).expect("item present")
    }

    #[test]
    fn preflight_clean_workspace_passes_all_six() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("preflight runs");
        assert!(report.passed(), "all six pass: {:?}", report.items.iter().filter(|i| i.blocked).collect::<Vec<_>>());
        assert_eq!(report.items.len(), 6);
        assert!(!item(&report, "barrier").blocked);
        assert!(item(&report, "barrier").fact.contains(".recovery-barrier.json"));
    }

    #[test]
    fn preflight_dirty_blocks_with_the_changed_paths() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty the tree");
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        let dirty = item(&report, "uncommitted");
        assert!(dirty.blocked);
        assert!(dirty.fact.contains("file.txt"), "names the changed path: {}", dirty.fact);
        assert_eq!(report.refusal().expect("refusal").kind, "workspace_dirty");
        assert!(!item(&report, "unmerged").blocked, "the other items still report");
    }

    #[test]
    fn preflight_unmerged_blocks_with_the_commit_count() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        let ws = Path::new(&record.path);
        std::fs::write(ws.join("file.txt"), "two\n").expect("change");
        git(ws, &["commit", "-am", "two"]);
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        let unmerged = item(&report, "unmerged");
        assert!(unmerged.blocked, "{unmerged:?}");
        assert!(unmerged.fact.contains("1 commit"), "names the count: {}", unmerged.fact);
        assert!(!item(&report, "uncommitted").blocked, "committed, so clean");
    }

    #[test]
    fn preflight_git_lock_blocks_naming_the_lock_file() {
        let s = scratch();
        let (table, main, record) = preflight_setup(&s);
        std::fs::write(main.join(".git/index.lock"), "").expect("plant lock");
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        let lock = item(&report, "git lock");
        assert!(lock.blocked);
        assert!(lock.fact.contains("index.lock"), "names the lock: {}", lock.fact);
    }

    #[test]
    fn preflight_occupied_blocks_naming_the_pid() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        let ws = Path::new(&record.path);
        std::fs::create_dir_all(ws.join("sub")).expect("subdir");
        let mut sleeper =
            Command::new("sleep").arg("60").current_dir(ws.join("sub")).spawn().expect("spawn sleeper in tree");
        let pid = sleeper.id();
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        sleeper.kill().expect("kill sleeper by exact pid");
        let _ = sleeper.wait();
        let occupancy = item(&report, "occupancy");
        assert!(occupancy.blocked, "{occupancy:?}");
        assert!(occupancy.fact.contains(&pid.to_string()), "names the pid: {}", occupancy.fact);
    }

    #[test]
    fn preflight_active_write_lease_blocks_and_stale_does_not() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        let store = crate::orchestration::leases::Store::new(&s.0);
        let mut leases = crate::orchestration::leases::Table::default();
        let live = crate::orchestration::leases::TerminalFacts {
            address: "t7".into(),
            state: crate::orchestration::leases::TerminalState::Live,
            pid: 42,
            started_ms: 100,
            exit_code: None,
            signal: None,
        };
        let held = store.try_acquire(&mut leases, &record.workspace_id, &record.path, &live, 1000).expect("acquire");
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        let lease_item = item(&report, "lease");
        assert!(lease_item.blocked, "{lease_item:?}");
        assert!(lease_item.fact.contains(&held.lease_id), "names the lease: {}", lease_item.fact);
        assert!(lease_item.fact.contains("t7"), "names the owner terminal: {}", lease_item.fact);

        let finished = crate::orchestration::leases::TerminalFacts {
            state: crate::orchestration::leases::TerminalState::Finished,
            exit_code: Some(0),
            ..live
        };
        crate::orchestration::leases::classify_on_finish(&mut leases, &finished, 2000);
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        assert!(!item(&report, "lease").blocked, "a proven-dead owner does not hold the workspace");
    }

    #[test]
    fn preflight_unreadable_lease_table_blocks_the_lease_item() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        let mut leases = crate::orchestration::leases::Table::default();
        leases.unreadable = Some(format!("{}: permission denied", s.0.join("leases.json").display()));
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        let lease_item = item(&report, "lease");
        assert!(lease_item.blocked, "unreadable is blocked, never pass: {lease_item:?}");
        assert!(lease_item.fact.contains("permission denied"));
    }

    #[test]
    fn preflight_barrier_refuses_the_whole_preflight_first() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        // Dirty the tree too: the barrier refusal must win over every item.
        std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty");
        let barrier_path = s.0.join(".recovery-barrier.json");
        std::fs::write(&barrier_path, "{}").expect("barrier");
        let leases = crate::orchestration::leases::Table::default();
        let err = preflight(&table, &leases, &barrier_path, &record.workspace_id, "main", &[std::process::id()])
            .expect_err("barrier refuses outright");
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains(".recovery-barrier.json"), "names the barrier: {}", err.message);
    }

    #[test]
    fn preflight_missing_worktree_blocks_rather_than_passes() {
        let s = scratch();
        let (table, _main, record) = preflight_setup(&s);
        std::fs::remove_dir_all(&record.path).expect("remove the worktree dir");
        let leases = crate::orchestration::leases::Table::default();
        let report = preflight(
            &table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("runs");
        assert!(item(&report, "uncommitted").blocked, "an unevaluable item blocks: {:?}", item(&report, "uncommitted"));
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
        let (mut table, main, record) = preflight_setup(&s);
        let ws = Path::new(&record.path);
        commit_in(ws, "file.txt", "two\n", "two");
        let ws_head = git::verify_commit(ws, "HEAD").expect("ws head");
        let locks = MergeLocks::new();
        let outcome = merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(id))
            .await
            .expect("fast-forward merge");
        assert!(outcome.fast_forward);
        assert_eq!(outcome.head_after, ws_head);
        assert_eq!(outcome.generation, 2, "the merge raised the record generation");
        assert_eq!(table.workspaces[&record.workspace_id].generation, 2);
        assert_eq!(git::verify_commit(&main, "HEAD").expect("main head"), ws_head);
        assert!(git::status_porcelain(&main).expect("status").trim().is_empty());
    }

    #[tokio::test]
    async fn merge_clean_non_fast_forward() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        commit_in(Path::new(&record.path), "file.txt", "ws\n", "ws change");
        commit_in(&main, "other.txt", "main\n", "main change");
        let locks = MergeLocks::new();
        let outcome = merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(id))
            .await
            .expect("clean merge");
        assert!(!outcome.fast_forward, "both sides moved: a merge commit, not a fast-forward");
        assert_eq!(std::fs::read_to_string(main.join("file.txt")).expect("ws change present"), "ws\n");
        assert_eq!(std::fs::read_to_string(main.join("other.txt")).expect("main change present"), "main\n");
        assert!(git::status_porcelain(&main).expect("status").trim().is_empty());
    }

    #[tokio::test]
    async fn merge_conflict_aborts_and_leaves_the_target_untouched() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        commit_in(&main, "file.txt", "main version\n", "main rewrites");
        commit_in(Path::new(&record.path), "file.txt", "ws version\n", "ws rewrites");
        let head_before = git::verify_commit(&main, "HEAD").expect("main head before");
        let locks = MergeLocks::new();
        let err = merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(id))
            .await
            .expect_err("conflicting merge refused");
        assert_eq!(err.kind, KIND_MERGE_CONFLICT);
        assert!(err.message.contains("file.txt"), "names the conflicted path: {}", err.message);
        assert_eq!(
            git::verify_commit(&main, "HEAD").expect("main head after"),
            head_before,
            "the target head is unchanged"
        );
        assert!(git::status_porcelain(&main).expect("status").trim().is_empty(), "the aborted merge left a clean tree");
        assert_eq!(
            table.workspaces[&record.workspace_id].generation, 1,
            "a refused merge does not bump the generation"
        );
    }

    #[tokio::test]
    async fn merge_refuses_when_the_main_checkout_is_on_another_branch() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        commit_in(Path::new(&record.path), "file.txt", "two\n", "two");
        git(&main, &["switch", "-c", "other"]);
        let head_before = git::verify_commit(&main, "HEAD").expect("head before");
        let locks = MergeLocks::new();
        let err = merge_workspace(&locks, &record, &main, Some("main"), &noop_hook, |id| table.bump_generation(id))
            .await
            .expect_err("wrong target branch refused");
        assert_eq!(err.kind, KIND_MERGE_TARGET);
        assert!(err.message.contains("other") && err.message.contains("main"), "names both branches: {}", err.message);
        assert_eq!(git::verify_commit(&main, "HEAD").expect("head after"), head_before, "nothing was merged");
        assert_eq!(git::current_branch(&main).expect("current branch"), "other");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_merges_of_one_repo_do_not_interleave() {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, Mutex};
        let s = scratch();
        let (mut table, main, _record) = preflight_setup(&s);
        let second = create_workspace(&mut table, &s.0.join("root"), &main, "beta", "topic/beta", "main", 3000)
            .expect("second workspace")
            .record;
        let first = table.workspaces.values().find(|w| w.name == "alpha").expect("first").clone();
        commit_in(Path::new(&first.path), "a.txt", "a\n", "a change");
        commit_in(Path::new(&second.path), "b.txt", "b\n", "b change");

        let shared = Arc::new(Mutex::new(table));
        let locks = Arc::new(MergeLocks::new());
        let seq = Arc::new(AtomicU64::new(0));
        let events: Arc<Mutex<Vec<(u64, String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let hook = {
            let seq = seq.clone();
            let events = events.clone();
            move |step: &str, id: &str| {
                events.lock().expect("events").push((
                    seq.fetch_add(1, Ordering::SeqCst),
                    step.to_string(),
                    id.to_string(),
                ));
            }
        };
        let bump_for = |shared: &Arc<Mutex<Table>>| {
            let shared = shared.clone();
            move |id: &str| shared.lock().expect("table").bump_generation(id)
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

    #[test]
    fn remove_success_leaves_no_directory_branch_or_record() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        let leases = crate::orchestration::leases::Table::default();
        let removed = remove_workspace(
            &mut table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect("clean removal");
        assert_eq!(removed.workspace_id, record.workspace_id);
        assert!(!Path::new(&record.path).exists(), "the directory is gone");
        assert!(!git::branch_exists(&main, &record.branch), "the branch is deleted");
        assert!(!table.workspaces.contains_key(&record.workspace_id), "the record is gone");
        let listed = git::worktree_list(&main).expect("list");
        assert!(!listed.iter().any(|e| e.path == Path::new(&record.path)), "no worktree registration remains");
    }

    #[test]
    fn remove_refuses_on_a_dirty_tree() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        std::fs::write(Path::new(&record.path).join("file.txt"), "changed\n").expect("dirty");
        let leases = crate::orchestration::leases::Table::default();
        let err = remove_workspace(
            &mut table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect_err("dirty refused");
        assert_eq!(err.kind, "workspace_dirty");
        assert!(
            Path::new(&record.path).exists()
                && table.workspaces.contains_key(&record.workspace_id)
                && git::branch_exists(&main, &record.branch),
            "nothing changed"
        );
    }

    #[test]
    fn remove_refuses_on_an_unmerged_branch() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        commit_in(Path::new(&record.path), "file.txt", "two\n", "two");
        let leases = crate::orchestration::leases::Table::default();
        let err = remove_workspace(
            &mut table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect_err("unmerged refused");
        assert_eq!(err.kind, "workspace_unmerged");
        assert!(
            Path::new(&record.path).exists()
                && table.workspaces.contains_key(&record.workspace_id)
                && git::branch_exists(&main, &record.branch),
            "nothing changed"
        );
    }

    #[test]
    fn remove_refuses_on_an_active_lease() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        let store = crate::orchestration::leases::Store::new(&s.0);
        let mut leases = crate::orchestration::leases::Table::default();
        let live = crate::orchestration::leases::TerminalFacts {
            address: "t7".into(),
            state: crate::orchestration::leases::TerminalState::Live,
            pid: 42,
            started_ms: 100,
            exit_code: None,
            signal: None,
        };
        store.try_acquire(&mut leases, &record.workspace_id, &record.path, &live, 1000).expect("acquire");
        let err = remove_workspace(
            &mut table,
            &leases,
            &s.0.join(".recovery-barrier.json"),
            &record.workspace_id,
            "main",
            &[std::process::id()],
        )
        .expect_err("leased refused");
        assert_eq!(err.kind, "lease_held");
        assert!(
            Path::new(&record.path).exists()
                && table.workspaces.contains_key(&record.workspace_id)
                && git::branch_exists(&main, &record.branch),
            "nothing changed"
        );
    }

    #[test]
    fn remove_refuses_on_a_set_barrier() {
        let s = scratch();
        let (mut table, main, record) = preflight_setup(&s);
        let barrier_path = s.0.join(".recovery-barrier.json");
        std::fs::write(&barrier_path, "{}").expect("barrier");
        let leases = crate::orchestration::leases::Table::default();
        let err =
            remove_workspace(&mut table, &leases, &barrier_path, &record.workspace_id, "main", &[std::process::id()])
                .expect_err("barrier refused");
        assert_eq!(err.kind, "recovery_required");
        assert!(
            Path::new(&record.path).exists()
                && table.workspaces.contains_key(&record.workspace_id)
                && git::branch_exists(&main, &record.branch),
            "nothing changed"
        );
    }
}
