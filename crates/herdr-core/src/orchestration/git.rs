//! Typed wrappers over the git commands the workspace layer needs.
//!
//! Every call is `tokio::process::Command` with explicit argv, `kill_on_drop(true)`,
//! bounded by `ORCH_SUBPROCESS_LIMIT`, and guarded by an explicit timeout; there
//! is no shell. A failure returns a typed error naming the command and git's own
//! stderr (or timeout duration). Output parsing is limited to porcelain formats.

use crate::rpc::RpcError;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::process::Command;

pub const KIND_GIT: &str = "git_failed";
pub const GIT_TIMEOUT: Duration = Duration::from_secs(30);
pub const GIT_MERGE_TIMEOUT: Duration = Duration::from_secs(60);

/// One entry of `git worktree list --porcelain`.
#[derive(Clone, Debug, PartialEq)]
pub struct WorktreeInfo {
    pub path: PathBuf,
    pub head: Option<String>,
    /// Full ref, for example `refs/heads/topic`; `None` when detached.
    pub branch: Option<String>,
}

fn git_error(cwd: &Path, args: &[&str], stderr: &str) -> RpcError {
    RpcError::new(
        KIND_GIT,
        format!("`git {}` failed in {}: {}", args.join(" "), cwd.display(), stderr.trim()),
        format!("run `git -C {} status` to inspect the checkout", cwd.display()),
    )
}

async fn run_git_with_timeout(cwd: &Path, args: &[&str], timeout: Duration) -> Result<String, RpcError> {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(cwd).args(args).kill_on_drop(true);
    let output = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| git_error(cwd, args, &format!("timed out after {}s", timeout.as_secs())))?
        .map_err(|e| git_error(cwd, args, &format!("cannot run git: {e}")))?;
    if !output.status.success() {
        return Err(git_error(cwd, args, &String::from_utf8_lossy(&output.stderr)));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Runs `git <args>` in `cwd` and returns stdout. A non-zero exit or timeout
/// is a typed error carrying git's stderr.
pub async fn run_git(cwd: &Path, args: &[&str]) -> Result<String, RpcError> {
    run_git_with_timeout(cwd, args, GIT_TIMEOUT).await
}

/// The resolved git common directory for a checkout: the directory every
/// linked worktree of one repository shares. This is the repository identity,
/// never a checkout path string.
pub async fn common_dir(checkout: &Path) -> Result<PathBuf, RpcError> {
    let text = run_git(checkout, &["rev-parse", "--git-common-dir"]).await?;
    let shown = PathBuf::from(text.trim());
    let absolute = if shown.is_absolute() { shown } else { checkout.join(shown) };
    absolute.canonicalize().map_err(|e| {
        git_error(checkout, &["rev-parse", "--git-common-dir"], &format!("cannot resolve {}: {e}", absolute.display()))
    })
}

/// The `origin` remote URL of a checkout, when it has one.
pub async fn remote_identity(checkout: &Path) -> Option<String> {
    let text = run_git(checkout, &["remote", "get-url", "origin"]).await.ok()?;
    let url = text.trim();
    (!url.is_empty()).then(|| url.to_string())
}

/// Resolves a ref to the commit it names (`<ref>^{commit}`), refusing a ref
/// that does not exist.
pub async fn verify_commit(checkout: &Path, reference: &str) -> Result<String, RpcError> {
    let text = run_git(checkout, &["rev-parse", "--verify", &format!("{reference}^{{commit}}")]).await?;
    Ok(text.trim().to_string())
}

/// Whether `refs/heads/<branch>` exists in this repository.
pub async fn branch_exists(checkout: &Path, branch: &str) -> bool {
    verify_commit(checkout, &format!("refs/heads/{branch}")).await.is_ok()
}

/// `git worktree add -b <branch> <path> <base>`: a new branch at a new path.
pub async fn worktree_add_new_branch(checkout: &Path, path: &Path, branch: &str, base: &str) -> Result<(), RpcError> {
    run_git(checkout, &["worktree", "add", "-b", branch, &path.to_string_lossy(), base]).await?;
    Ok(())
}

/// `git worktree add <path> <branch>`: attach an existing branch, unmoved.
pub async fn worktree_add_existing_branch(checkout: &Path, path: &Path, branch: &str) -> Result<(), RpcError> {
    run_git(checkout, &["worktree", "add", &path.to_string_lossy(), branch]).await?;
    Ok(())
}

/// `git branch -D <branch>`: drops a branch this call created before its
/// worktree could be added, so a failed creation leaves nothing behind.
pub async fn branch_delete(checkout: &Path, branch: &str) -> Result<(), RpcError> {
    run_git(checkout, &["branch", "-D", branch]).await?;
    Ok(())
}

/// `git worktree remove --force <path>`.
pub async fn worktree_remove(checkout: &Path, path: &Path) -> Result<(), RpcError> {
    run_git(checkout, &["worktree", "remove", "--force", &path.to_string_lossy()]).await?;
    Ok(())
}

/// `git worktree list --porcelain`, parsed entry by entry.
pub async fn worktree_list(checkout: &Path) -> Result<Vec<WorktreeInfo>, RpcError> {
    let text = run_git(checkout, &["worktree", "list", "--porcelain"]).await?;
    let mut entries = Vec::new();
    let mut current: Option<WorktreeInfo> = None;
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            if let Some(done) = current.take() {
                entries.push(done);
            }
            current = Some(WorktreeInfo { path: PathBuf::from(path), head: None, branch: None });
        } else if let Some(entry) = current.as_mut() {
            if let Some(head) = line.strip_prefix("HEAD ") {
                entry.head = Some(head.to_string());
            } else if let Some(branch) = line.strip_prefix("branch ") {
                entry.branch = Some(branch.to_string());
            }
        }
    }
    if let Some(done) = current.take() {
        entries.push(done);
    }
    Ok(entries)
}

/// `git status --porcelain` for a checkout: empty when clean.
pub async fn status_porcelain(checkout: &Path) -> Result<String, RpcError> {
    run_git(checkout, &["status", "--porcelain"]).await
}

/// `git status --porcelain --untracked-files=no` for a checkout: empty when
/// tracked files have no uncommitted modifications or staged changes.
pub async fn tracked_status_porcelain(checkout: &Path) -> Result<String, RpcError> {
    run_git(checkout, &["status", "--porcelain", "--untracked-files=no"]).await
}

/// `git branch --show-current`: empty when detached.
pub async fn current_branch(checkout: &Path) -> Result<String, RpcError> {
    Ok(run_git(checkout, &["branch", "--show-current"]).await?.trim().to_string())
}

/// `git rev-list --count <range>`: how many commits the range holds.
pub async fn rev_list_count(checkout: &Path, range: &str) -> Result<u64, RpcError> {
    let text = run_git(checkout, &["rev-list", "--count", range]).await?;
    text.trim().parse::<u64>().map_err(|_| {
        git_error(checkout, &["rev-list", "--count", range], &format!("unparseable count {:?}", text.trim()))
    })
}

/// `git branch -d <branch>`: the safe delete, refused by git itself unless
/// the branch is merged. Removal uses only this form.
pub async fn branch_delete_merged(checkout: &Path, branch: &str) -> Result<(), RpcError> {
    run_git(checkout, &["branch", "-d", branch]).await?;
    Ok(())
}

/// `git merge --no-edit <branch>` in `cwd`. A conflict is an ordinary
/// failure here; the caller reads the unmerged paths and aborts.
pub async fn merge_no_edit(cwd: &Path, branch: &str) -> Result<(), RpcError> {
    run_git_with_timeout(cwd, &["merge", "--no-edit", branch], GIT_MERGE_TIMEOUT).await?;
    Ok(())
}

/// `git merge --abort`: restores the tree a refused merge touched.
pub async fn merge_abort(cwd: &Path) -> Result<(), RpcError> {
    run_git(cwd, &["merge", "--abort"]).await?;
    Ok(())
}

/// Paths with unresolved conflicts (`git diff --name-only --diff-filter=U`).
pub async fn unmerged_paths(cwd: &Path) -> Result<Vec<String>, RpcError> {
    let text = run_git(cwd, &["diff", "--name-only", "--diff-filter=U"]).await?;
    Ok(text.lines().map(str::to_string).filter(|line| !line.is_empty()).collect())
}

/// Whether `ancestor` is an ancestor of `descendant`
/// (`git merge-base --is-ancestor`, exit-status only).
pub async fn is_ancestor(cwd: &Path, ancestor: &str, descendant: &str) -> bool {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(cwd)
        .args(["merge-base", "--is-ancestor", ancestor, descendant])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    matches!(tokio::time::timeout(GIT_TIMEOUT, cmd.status()).await, Ok(Ok(status)) if status.success())
}

/// Whether a checkout is a bare repository (`git rev-parse
/// --is-bare-repository`). A bare repository has no working tree, so it can
/// never host a torcho workspace.
pub async fn is_bare(checkout: &Path) -> Result<bool, RpcError> {
    let text = run_git(checkout, &["rev-parse", "--is-bare-repository"]).await?;
    Ok(text.trim() == "true")
}

/// The main worktree for a common directory: the first entry of
/// `git --git-dir=<common> worktree list --porcelain`, which git itself
/// defines as the main worktree. Never reconstructed from the common
/// directory's parent, which is wrong for bare repositories and submodules.
pub async fn main_worktree(common_dir: &Path) -> Result<PathBuf, RpcError> {
    let _permit = crate::orchestration::subprocess_permit().await;
    let git_dir = format!("--git-dir={}", common_dir.display());
    let args = ["worktree", "list", "--porcelain"];
    let mut cmd = Command::new("git");
    cmd.arg(&git_dir).args(args).kill_on_drop(true);
    let output = tokio::time::timeout(GIT_TIMEOUT, cmd.output())
        .await
        .map_err(|_| git_error(common_dir, &args, &format!("timed out after {}s", GIT_TIMEOUT.as_secs())))?
        .map_err(|e| git_error(common_dir, &args, &format!("cannot run git: {e}")))?;
    if !output.status.success() {
        return Err(git_error(common_dir, &args, &String::from_utf8_lossy(&output.stderr)));
    }
    let text = String::from_utf8_lossy(&output.stdout);
    for line in text.lines() {
        if let Some(path) = line.strip_prefix("worktree ") {
            return Ok(PathBuf::from(path));
        }
    }
    Err(git_error(common_dir, &args, "no worktree entry in the output"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn zero_timeout_returns_typed_git_error() {
        let dir = std::env::temp_dir();
        let err = run_git_with_timeout(&dir, &["--version"], Duration::ZERO).await.expect_err("zero timeout must fail");
        assert_eq!(err.kind, KIND_GIT);
        assert!(err.message.contains("timed out"), "{}", err.message);
    }
}
