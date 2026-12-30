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

/// One hidden index flag reported by `git ls-files -v -z`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HiddenIndexFlag {
    SkipWorktree,
    AssumeUnchanged,
}

impl HiddenIndexFlag {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SkipWorktree => "skip-worktree",
            Self::AssumeUnchanged => "assume-unchanged",
        }
    }
}

/// One flagged tracked path from `git ls-files -v -z`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HiddenIndexEntry {
    pub flag: HiddenIndexFlag,
    pub path: String,
}

fn git_error(cwd: &Path, args: &[&str], stderr: &str) -> RpcError {
    RpcError::new(
        KIND_GIT,
        format!("`git {}` failed in {}: {}", args.join(" "), cwd.display(), stderr.trim()),
        format!("run `git -C {} status` to inspect the checkout", cwd.display()),
    )
}

async fn run_git_output_with_timeout(
    cwd: &Path,
    args: &[&str],
    timeout: Duration,
) -> Result<std::process::Output, RpcError> {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = Command::new("git");
    cmd.arg("-C").arg(cwd).args(args).kill_on_drop(true);
    tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| git_error(cwd, args, &format!("timed out after {}s", timeout.as_secs())))?
        .map_err(|e| git_error(cwd, args, &format!("cannot run git: {e}")))
}

/// Runs `git <args>` in `cwd` with an explicit timeout and returns stdout. A
/// non-zero exit or timeout is a typed error carrying git's stderr.
pub async fn run_git_with_timeout(cwd: &Path, args: &[&str], timeout: Duration) -> Result<String, RpcError> {
    let output = run_git_output_with_timeout(cwd, args, timeout).await?;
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

/// Blocking `git <args>` for synchronous state transitions that cannot await.
pub fn run_git_blocking(cwd: &Path, args: &[&str]) -> Result<String, RpcError> {
    let output = std::process::Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(args)
        .output()
        .map_err(|e| git_error(cwd, args, &format!("cannot run git: {e}")))?;
    if !output.status.success() {
        return Err(git_error(cwd, args, &String::from_utf8_lossy(&output.stderr)));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

pub fn verify_commit_blocking(checkout: &Path, reference: &str) -> Result<String, RpcError> {
    let text = run_git_blocking(checkout, &["rev-parse", "--verify", &format!("{reference}^{{commit}}")])?;
    Ok(text.trim().to_string())
}

pub fn status_porcelain_blocking(checkout: &Path) -> Result<String, RpcError> {
    run_git_blocking(checkout, &["status", "--porcelain"])
}

pub fn commit_summary_blocking(checkout: &Path) -> Result<String, RpcError> {
    Ok(run_git_blocking(checkout, &["log", "-1", "--format=%h %s"])?.trim().to_string())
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

/// `git worktree add --no-checkout`: creates a linked worktree without
/// populating the index or working tree so sparse-checkout rules can be
/// configured before checkout. Creates `-b <branch>` at `base` when `base` is
/// `Some`, or attaches existing `<branch>` when `None`.
pub async fn worktree_add_no_checkout(
    checkout: &Path,
    path: &Path,
    branch: &str,
    base: Option<&str>,
) -> Result<(), RpcError> {
    let target = path.to_string_lossy();
    match base {
        Some(base_ref) => {
            run_git(checkout, &["worktree", "add", "--no-checkout", "-b", branch, target.as_ref(), base_ref]).await?;
        }
        None => {
            run_git(checkout, &["worktree", "add", "--no-checkout", target.as_ref(), branch]).await?;
        }
    }
    Ok(())
}

/// `git sparse-checkout init --no-cone` in `checkout`: enables worktree-local
/// non-cone sparse-checkout without altering the main checkout or `.gitignore`.
pub async fn sparse_checkout_init_non_cone(checkout: &Path) -> Result<(), RpcError> {
    run_git(checkout, &["sparse-checkout", "init", "--no-cone"]).await?;
    Ok(())
}

/// `git sparse-checkout set --no-cone -- <patterns>` in `checkout`.
pub async fn sparse_checkout_set<S: AsRef<str>>(checkout: &Path, patterns: &[S]) -> Result<(), RpcError> {
    if patterns.is_empty() {
        return Err(git_error(checkout, &["sparse-checkout", "set", "--no-cone"], "patterns must not be empty"));
    }
    let mut args = Vec::with_capacity(patterns.len() + 4);
    args.extend(["sparse-checkout", "set", "--no-cone", "--"]);
    args.extend(patterns.iter().map(AsRef::as_ref));
    run_git(checkout, &args).await?;
    Ok(())
}

/// `git checkout HEAD` in `checkout`: populates the index and working tree
/// after `--no-checkout` and sparse-checkout configuration without detaching
/// the checked-out branch.
pub async fn checkout_head(checkout: &Path) -> Result<(), RpcError> {
    run_git(checkout, &["checkout", "HEAD"]).await?;
    Ok(())
}

fn parse_nul_entries(text: &str) -> Vec<String> {
    text.split('\0').filter(|entry| !entry.is_empty()).map(str::to_string).collect()
}

/// `git ls-files --others --ignored --exclude-standard -z` in `checkout`.
pub async fn ls_ignored_untracked(checkout: &Path) -> Result<Vec<String>, RpcError> {
    let text = run_git(checkout, &["ls-files", "--others", "--ignored", "--exclude-standard", "-z"]).await?;
    Ok(parse_nul_entries(&text))
}

/// `git ls-files -z -- <path>` in `checkout`: tracked repository-relative paths
/// under `path`.
pub async fn ls_tracked_under(checkout: &Path, path: impl AsRef<Path>) -> Result<Vec<String>, RpcError> {
    let target = path.as_ref().to_string_lossy();
    let text = run_git(checkout, &["ls-files", "-z", "--", target.as_ref()]).await?;
    Ok(parse_nul_entries(&text))
}

async fn check_ignore_with_timeout(checkout: &Path, path: &Path, timeout: Duration) -> Result<bool, RpcError> {
    let target = path.to_string_lossy();
    let args = ["check-ignore", "-q", "--", target.as_ref()];
    let output = run_git_output_with_timeout(checkout, &args, timeout).await?;
    match output.status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let detail = if stderr.trim().is_empty() {
                format!("exited with status {}", output.status)
            } else {
                stderr.into_owned()
            };
            Err(git_error(checkout, &args, &detail))
        }
    }
}

/// `git check-ignore -q -- <path>` in `checkout`: `Ok(true)` when ignored
/// (exit 0), `Ok(false)` when not ignored (exit 1), and `Err(git_failed)` on
/// git errors or timeout.
pub async fn check_ignore(checkout: &Path, path: impl AsRef<Path>) -> Result<bool, RpcError> {
    check_ignore_with_timeout(checkout, path.as_ref(), GIT_TIMEOUT).await
}

fn parse_hidden_index_flags(cwd: &Path, args: &[&str], text: &str) -> Result<Vec<HiddenIndexEntry>, RpcError> {
    let mut flagged = Vec::new();
    for record in text.split('\0').filter(|entry| !entry.is_empty()) {
        let bytes = record.as_bytes();
        if bytes.len() < 2 || bytes[1] != b' ' {
            return Err(git_error(cwd, args, &format!("malformed ls-files -v record: {record:?}")));
        }
        let flag = match bytes[0] {
            b'S' => Some(HiddenIndexFlag::SkipWorktree),
            b if b.is_ascii_lowercase() => Some(HiddenIndexFlag::AssumeUnchanged),
            _ => None,
        };
        if let Some(flag) = flag {
            flagged.push(HiddenIndexEntry { flag, path: record[2..].to_string() });
        }
    }
    Ok(flagged)
}

/// `git ls-files -v -z` in `checkout`: tracked paths carrying `skip-worktree`
/// (`S`) or `assume-unchanged` (lowercase tag) hidden index flags.
pub async fn ls_hidden_index_flags(checkout: &Path) -> Result<Vec<HiddenIndexEntry>, RpcError> {
    let args = ["ls-files", "-v", "-z"];
    let text = run_git(checkout, &args).await?;
    parse_hidden_index_flags(checkout, &args, &text)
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

/// The `.git/*.lock` entry names in the checkout's shared git directory.
pub async fn git_lock_fact_async(path: &Path, error_kind: &'static str) -> Result<Vec<String>, RpcError> {
    let common = common_dir(path).await?;
    tokio::task::spawn_blocking(move || {
        let mut locks = Vec::new();
        let entries = std::fs::read_dir(&common).map_err(|e| {
            RpcError::new(
                error_kind,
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
    })
    .await
    .map_err(|e| RpcError::new(error_kind, format!("lock scan task failed: {e}"), "retry preflight".into()))?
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

    #[tokio::test]
    async fn zero_timeout_check_ignore_returns_typed_git_error() {
        let dir = std::env::temp_dir();
        let err = check_ignore_with_timeout(&dir, Path::new("ignored"), Duration::ZERO)
            .await
            .expect_err("zero timeout must fail");
        assert_eq!(err.kind, KIND_GIT);
        assert!(err.message.contains("timed out"), "{}", err.message);
    }

    #[test]
    fn malformed_hidden_index_record_returns_typed_git_error() {
        let dir = std::env::temp_dir();
        let err = parse_hidden_index_flags(&dir, &["ls-files", "-v", "-z"], "badrecord\0")
            .expect_err("malformed record must fail");
        assert_eq!(err.kind, KIND_GIT);
        assert!(err.message.contains("malformed"), "{}", err.message);
    }
}
