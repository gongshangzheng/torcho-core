use super::*;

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
    let result = merge_locked(record, main_checkout, target_branch, bump).await;
    hook("leave", &record.workspace_id);
    result
}

async fn merge_locked<F>(
    record: &WorkspaceRecord,
    main_checkout: &Path,
    target_branch: Option<&str>,
    bump: F,
) -> Result<MergeOutcome, RpcError>
where
    F: FnOnce(&str) -> Result<u64, RpcError>,
{
    let current = git::current_branch(main_checkout).await?;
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
    let ws_head = git::verify_commit(ws_path, "HEAD").await?;
    let branch_head = git::verify_commit(main_checkout, &format!("refs/heads/{}", record.branch)).await?;
    if ws_head != branch_head {
        return Err(err(
            KIND_MISMATCH,
            format!(
                "workspace {} HEAD {ws_head} is not branch {} head {branch_head}",
                record.workspace_id, record.branch
            ),
            format!("inspect `git -C {} status`, then run `torcho workspace list`", record.path),
        ));
    }

    let head_before = git::verify_commit(main_checkout, "HEAD").await?;
    let fast_forward_possible = git::is_ancestor(main_checkout, &head_before, &branch_head).await;
    if let Err(merge_err) = git::merge_no_edit(main_checkout, &record.branch).await {
        let conflicts = git::unmerged_paths(main_checkout).await.unwrap_or_default();
        let _ = git::merge_abort(main_checkout).await;
        if !conflicts.is_empty() {
            return Err(err(
                KIND_MERGE_CONFLICT,
                format!("merging {} into {target} conflicts in: {}", record.branch, conflicts.join(", ")),
                "a person resolves it in the main checkout; nothing was merged or changed there".into(),
            ));
        }
        return Err(merge_err);
    }
    let head_after = git::verify_commit(main_checkout, "HEAD").await?;
    let generation = bump(&record.workspace_id)?;
    Ok(MergeOutcome {
        workspace_id: record.workspace_id.clone(),
        head_before,
        head_after,
        fast_forward: fast_forward_possible,
        generation,
    })
}
