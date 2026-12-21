//! Guards for the verify state: the bound worktree must be clean when work
//! enters verify and after acceptance, the entry commit is recorded, and the
//! verifier principal must differ from the driver.

use crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED;
use crate::orchestration::git;
use crate::orchestration::run::Run;
use crate::orchestration::workspace::Table as WorkspaceTable;
use crate::rpc::RpcError;
use std::collections::BTreeSet;
use std::path::Path;

pub const KIND_DIRTY_WORKTREE: &str = "worktree_dirty";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifyEntry {
    pub commit: String,
    pub summary: String,
}

pub fn dirty_paths(porcelain: &str) -> Vec<String> {
    porcelain.lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_string).collect()
}

pub fn dirty_worktree_error(paths: &[String]) -> RpcError {
    RpcError::new(
        KIND_DIRTY_WORKTREE,
        format!("worktree has uncommitted changes and cannot enter verify: {}", paths.join(", ")),
        "commit or discard the listed changes, then submit again",
    )
}

pub fn check_clean(paths: &[String]) -> Result<(), RpcError> {
    if paths.is_empty() { Ok(()) } else { Err(dirty_worktree_error(paths)) }
}

pub fn check_independent_verifier(driver: &str, verifier: &str) -> Result<(), RpcError> {
    let driver = driver.trim();
    let verifier = verifier.trim();
    if driver.is_empty() || verifier.is_empty() {
        return Err(RpcError::invalid_params("verification needs both a driver principal and a verifier principal"));
    }
    if driver == verifier {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("principal {verifier:?} drove this task and cannot sign it verified"),
            "route verification to an independent principal",
        ));
    }
    Ok(())
}

pub fn guard_signoff(driver: &str, verifier: &str, dirty: &[String]) -> Result<(), RpcError> {
    check_independent_verifier(driver, verifier)?;
    check_clean(dirty)
}

pub fn check_not_code_writer(verifier: &str, code_writers: &BTreeSet<String>) -> Result<(), RpcError> {
    let verifier = verifier.trim();
    if code_writers.contains(verifier) {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("principal {verifier:?} wrote code for this node and cannot sign it verified"),
            "route verification to an independent principal",
        ));
    }
    Ok(())
}

pub fn header(handle: &str, summary: &str) -> String {
    format!("[VERIFY] {handle} · {summary} · Ready for independent verifier.")
}

pub fn bound_worktree<'a>(record: &'a Run, workspaces: &'a WorkspaceTable) -> Option<&'a str> {
    record
        .workspace_id
        .as_deref()
        .and_then(|id| workspaces.workspaces.get(id))
        .map(|workspace| workspace.path.as_str())
        .or_else(|| record.chain.as_ref().and_then(|chain| chain.workspace_path.as_deref()))
}

pub fn guard_entry(record: &Run, workspaces: &WorkspaceTable) -> Result<Option<VerifyEntry>, RpcError> {
    let Some(worktree) = bound_worktree(record, workspaces) else {
        return Ok(None);
    };
    entry_sync(worktree).map(Some)
}

pub fn entry_sync(worktree: &str) -> Result<VerifyEntry, RpcError> {
    let path = Path::new(worktree);
    let porcelain = git::status_porcelain_blocking(path)?;
    check_clean(&dirty_paths(&porcelain))?;
    let commit = git::verify_commit_blocking(path, "HEAD")?;
    let summary = git::commit_summary_blocking(path)?;
    Ok(VerifyEntry { commit, summary })
}

pub async fn worktree_dirty_async(worktree: &str) -> Result<Vec<String>, RpcError> {
    let porcelain = git::status_porcelain(Path::new(worktree)).await?;
    Ok(dirty_paths(&porcelain))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn scratch(tag: &str) -> std::path::PathBuf {
        let dir = crate::test_tmp().join(format!("hc-verify-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch dir");
        dir
    }

    fn git(dir: &Path, args: &[&str]) {
        let output = Command::new("git").arg("-C").arg(dir).args(args).output().expect("git runs");
        assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    }

    fn repo(tag: &str) -> std::path::PathBuf {
        let dir = scratch(tag);
        git(&dir, &["init", "-b", "main"]);
        git(&dir, &["config", "user.email", "test@example.invalid"]);
        git(&dir, &["config", "user.name", "Test"]);
        std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
        git(&dir, &["add", "."]);
        git(&dir, &["commit", "-m", "seed commit"]);
        dir
    }

    #[test]
    fn dirty_worktree_is_refused_with_the_list() {
        let paths = dirty_paths(" M a.rs\n?? b.rs\n\n");
        assert_eq!(paths, vec!["M a.rs".to_string(), "?? b.rs".to_string()]);
        let error = check_clean(&paths).expect_err("dirty worktree refused");
        assert_eq!(error.kind, KIND_DIRTY_WORKTREE);
        assert!(error.message.contains("a.rs") && error.message.contains("b.rs"), "{}", error.message);
        check_clean(&[]).expect("clean worktree passes");
    }

    #[test]
    fn verifier_must_differ_from_driver() {
        let denied = check_independent_verifier("agent-1", "agent-1").expect_err("self verification denied");
        assert_eq!(denied.kind, KIND_SELF_VERIFICATION_DENIED);
        check_independent_verifier("agent-1", "reviewer-2").expect("independent verifier passes");
        let denied = guard_signoff("agent-1", "agent-1", &[]).expect_err("self signoff denied");
        assert_eq!(denied.kind, KIND_SELF_VERIFICATION_DENIED);
        let dirty = guard_signoff("agent-1", "reviewer-2", &[" M file.txt".to_string()])
            .expect_err("dirty worktree blocks signoff");
        assert_eq!(dirty.kind, KIND_DIRTY_WORKTREE);
    }

    #[test]
    fn header_names_handle_short_commit_subject_and_ready_reminder() {
        assert_eq!(
            header("node-1", "abc1234 seed commit"),
            "[VERIFY] node-1 · abc1234 seed commit · Ready for independent verifier."
        );
    }

    #[test]
    fn entry_records_head_and_refuses_untracked_or_modified_files() {
        let dir = repo("entry");
        let entry = entry_sync(dir.to_str().expect("utf8")).expect("clean repo enters verify");
        assert_eq!(entry.commit.len(), 40, "full commit persisted for exact comparison");
        assert!(entry.summary.ends_with(" seed commit"), "{}", entry.summary);
        assert!(entry.summary.starts_with(&entry.commit[..7]));

        std::fs::write(dir.join("untracked.log"), "noise\n").expect("untracked");
        let dirty = entry_sync(dir.to_str().expect("utf8")).expect_err("untracked file blocks verify");
        assert_eq!(dirty.kind, KIND_DIRTY_WORKTREE);
        assert!(dirty.message.contains("untracked.log"), "{}", dirty.message);

        std::fs::remove_file(dir.join("untracked.log")).expect("remove");
        std::fs::write(dir.join("file.txt"), "changed\n").expect("modify tracked");
        let dirty = entry_sync(dir.to_str().expect("utf8")).expect_err("modified file blocks verify");
        assert!(dirty.message.contains("file.txt"), "{}", dirty.message);

        let _ = std::fs::remove_dir_all(dir);
    }
}
