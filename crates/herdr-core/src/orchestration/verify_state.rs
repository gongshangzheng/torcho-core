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

pub fn check_signoff_criteria(
    assigned_criteria: &[String],
    signed_criteria: &BTreeSet<String>,
) -> Result<(), RpcError> {
    if assigned_criteria.is_empty() {
        return Err(RpcError::invalid_params("verification signoff requires at least one assigned criterion"));
    }
    if let Some(criterion) = signed_criteria
        .iter()
        .find(|criterion| !assigned_criteria.contains(criterion))
    {
        return Err(RpcError::invalid_params(format!(
            "criterion {criterion:?} is not part of this verifier assignment"
        )));
    }
    Ok(())
}

pub fn check_report_cannot_verify(
    report_disposed: bool,
    acceptance_passed: bool,
    exit_confirmed: bool,
) -> Result<(), RpcError> {
    if report_disposed && (!acceptance_passed || !exit_confirmed) {
        return Err(RpcError::new(
            "verification_incomplete",
            "a report disposition cannot substitute for accepted work and a confirmed exit",
            "keep the run in verification until acceptance and exit facts both pass",
        ));
    }
    Ok(())
}

/// Who may sign a Verifier Node's `VerificationPassed`. The assigned verifier
/// signs its own current verify Run; an authorized upstream signs the current
/// execution Run. Drivers, Executors, actual delivery writers, replaced Runs,
/// and unproven identities are refused on both accept and reject.
pub struct VerifierSignoff<'a> {
    pub verify_run_id: &'a str,
    pub verify_agent_uuid: &'a str,
    pub execution_run_id: &'a str,
    pub driver_agent_uuid: &'a str,
    pub writer_agent_uuids: &'a BTreeSet<String>,
    pub upstream_authorized: bool,
}

fn check_signoff_identity(driver: &str, signer: &str, signer_run_id: &str) -> Result<(), RpcError> {
    if driver.trim().is_empty() {
        return Err(RpcError::invalid_params("verification signoff requires a nonempty driver principal"));
    }
    if signer.trim().is_empty() || signer_run_id.trim().is_empty() {
        return Err(RpcError::invalid_params("verification signoff requires a nonempty signer principal and Run"));
    }
    Ok(())
}

pub fn guard_verifier_signoff(
    signer_agent_uuid: &str,
    signer_run_id: &str,
    signer_work_role: Option<&str>,
    dirty: &[String],
    bound: &VerifierSignoff<'_>,
) -> Result<(), RpcError> {
    check_signoff_identity(bound.driver_agent_uuid, signer_agent_uuid, signer_run_id)?;
    check_clean(dirty)?;
    let signer = signer_agent_uuid.trim();
    if signer == bound.driver_agent_uuid.trim() || bound.writer_agent_uuids.contains(signer) {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("principal {signer:?} drove or wrote the delivery and cannot sign it"),
            "route verification to the assigned independent verifier or an authorized upstream principal",
        ));
    }
    if signer_work_role.is_some_and(|role| {
        crate::orchestration::roles::WorkRole::parse(role).ok() == Some(crate::orchestration::roles::WorkRole::Executor)
    }) {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("principal {signer:?} carries the Executor work role and cannot sign verification"),
            "an Executor cannot sign accept or reject; use the assigned verifier or authorized upstream",
        ));
    }
    if signer == bound.verify_agent_uuid.trim() && signer_run_id.trim() == bound.verify_run_id.trim() {
        return Ok(());
    }
    if bound.upstream_authorized && signer_run_id.trim() == bound.execution_run_id.trim() {
        return Ok(());
    }
    Err(RpcError::new(
        KIND_SELF_VERIFICATION_DENIED,
        format!(
            "principal {signer:?} at run {signer_run_id:?} is not the current verifier or authorized upstream signer"
        ),
        "sign only from the current verify Run or through an authorized upstream principal bound to the execution Run",
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifierSignoffBinding {
    pub verify_run_id: String,
    pub verify_agent_uuid: String,
    pub execution_run_id: String,
    pub driver_agent_uuid: String,
    pub writer_agent_uuids: BTreeSet<String>,
    pub snapshot_sha256: String,
}

impl VerifierSignoffBinding {
    pub fn verify(
        &self,
        signer_agent_uuid: &str,
        signer_run_id: &str,
        signer_work_role: Option<&str>,
        snapshot_sha256: Option<&str>,
        dirty: &[String],
        upstream_authorized: bool,
    ) -> Result<(), RpcError> {
        check_signoff_identity(&self.driver_agent_uuid, signer_agent_uuid, signer_run_id)?;
        let Some(snapshot) = snapshot_sha256.map(str::trim).filter(|value| !value.is_empty()) else {
            return Err(RpcError::new(
                crate::orchestration::verifier_assignment::KIND_SNAPSHOT_MISMATCH,
                "verification signoff requires the current submission snapshot",
                "submit the current snapshot through the trusted task service",
            ));
        };
        if snapshot != self.snapshot_sha256 {
            return Err(RpcError::new(
                crate::orchestration::verifier_assignment::KIND_SNAPSHOT_MISMATCH,
                "verification signoff snapshot does not match the bound verifier assignment",
                "reload the current submission and sign off only its current criteria",
            ));
        }
        let bound = VerifierSignoff {
            verify_run_id: &self.verify_run_id,
            verify_agent_uuid: &self.verify_agent_uuid,
            execution_run_id: &self.execution_run_id,
            driver_agent_uuid: &self.driver_agent_uuid,
            writer_agent_uuids: &self.writer_agent_uuids,
            upstream_authorized,
        };
        guard_verifier_signoff(signer_agent_uuid, signer_run_id, signer_work_role, dirty, &bound)
    }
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
    fn verifier_signoff_requires_current_run_and_rejects_driver_writers_and_role_switch() {
        let writers = BTreeSet::from(["exec-writer".to_string()]);
        let bound = VerifierSignoff {
            verify_run_id: "verify-run",
            verify_agent_uuid: "verify-agent",
            execution_run_id: "exec-run",
            driver_agent_uuid: "driver",
            writer_agent_uuids: &writers,
            upstream_authorized: true,
        };
        guard_verifier_signoff("verify-agent", "verify-run", Some("verifier"), &[], &bound).unwrap();
        guard_verifier_signoff("upstream", "exec-run", Some("architect"), &[], &bound).unwrap();

        assert_eq!(
            guard_verifier_signoff("verify-agent", "old-run", Some("verifier"), &[], &bound).unwrap_err().kind,
            KIND_SELF_VERIFICATION_DENIED
        );
        assert_eq!(
            guard_verifier_signoff("driver", "exec-run", Some("architect"), &[], &bound).unwrap_err().kind,
            KIND_SELF_VERIFICATION_DENIED
        );
        assert_eq!(
            guard_verifier_signoff("exec-writer", "exec-run", Some("architect"), &[], &bound).unwrap_err().kind,
            KIND_SELF_VERIFICATION_DENIED
        );
        assert_eq!(
            guard_verifier_signoff("switcher", "exec-run", Some("executor"), &[], &bound).unwrap_err().kind,
            KIND_SELF_VERIFICATION_DENIED
        );
        assert_eq!(
            guard_verifier_signoff("", "exec-run", Some("architect"), &[], &bound).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            guard_verifier_signoff("   ", "exec-run", Some("architect"), &[], &bound).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            guard_verifier_signoff("upstream", "  ", Some("architect"), &[], &bound).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            guard_verifier_signoff("upstream", "exec-run", Some("architect"), &[" M x".into()], &bound)
                .unwrap_err()
                .kind,
            KIND_DIRTY_WORKTREE
        );
    }

    #[test]
    fn verifier_signoff_rejects_missing_driver_for_assigned_and_upstream_signers() {
        let mut binding = VerifierSignoffBinding {
            verify_run_id: "verify-run".into(),
            verify_agent_uuid: "verify-agent".into(),
            execution_run_id: "exec-run".into(),
            driver_agent_uuid: String::new(),
            writer_agent_uuids: BTreeSet::new(),
            snapshot_sha256: "a".repeat(64),
        };
        for driver in ["", "   "] {
            binding.driver_agent_uuid = driver.into();
            for (signer, run, role, upstream) in [
                ("verify-agent", "verify-run", "verifier", false),
                ("upstream", "exec-run", "architect", true),
            ] {
                for snapshot in [Some(binding.snapshot_sha256.as_str()), None] {
                    let error = binding.verify(signer, run, Some(role), snapshot, &[], upstream).unwrap_err();
                    assert_eq!(error.kind, "invalid_params");
                }
            }
        }
    }

    #[test]
    fn verifier_signoff_binding_requires_identity_before_snapshot() {
        let binding = VerifierSignoffBinding {
            verify_run_id: "verify-run".into(),
            verify_agent_uuid: "verify-agent".into(),
            execution_run_id: "exec-run".into(),
            driver_agent_uuid: "driver".into(),
            writer_agent_uuids: BTreeSet::new(),
            snapshot_sha256: "a".repeat(64),
        };

        assert_eq!(
            binding.verify("", "verify-run", Some("verifier"), None, &[], false).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            binding.verify("   ", "verify-run", Some("verifier"), None, &[], false).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            binding.verify("verify-agent", "  ", Some("verifier"), Some(&"a".repeat(64)), &[], false).unwrap_err().kind,
            "invalid_params"
        );
        assert_eq!(
            binding.verify("verify-agent", "verify-run", Some("verifier"), None, &[], false).unwrap_err().kind,
            crate::orchestration::verifier_assignment::KIND_SNAPSHOT_MISMATCH
        );
    }

    #[test]
    fn signoff_criteria_and_report_disposition_do_not_authorize_verification() {
        let assigned = vec!["criterion-a".to_string(), "criterion-b".to_string()];
        check_signoff_criteria(&assigned, &BTreeSet::new()).expect("unsigned criteria remain pending");
        check_signoff_criteria(&assigned, &BTreeSet::from(["criterion-a".to_string()]))
            .expect("a subset of assigned criteria may be signed");
        assert_eq!(
            check_signoff_criteria(&assigned, &BTreeSet::from(["criterion-c".to_string()]))
                .unwrap_err()
                .kind,
            "invalid_params"
        );
        assert_eq!(
            check_signoff_criteria(&[], &BTreeSet::new()).unwrap_err().kind,
            "invalid_params"
        );

        assert_eq!(
            check_report_cannot_verify(true, false, true).unwrap_err().kind,
            "verification_incomplete"
        );
        assert_eq!(
            check_report_cannot_verify(true, true, false).unwrap_err().kind,
            "verification_incomplete"
        );
        check_report_cannot_verify(true, true, true).expect("a report adds no requirement beyond the two facts");
        check_report_cannot_verify(false, false, false).expect("an unknown report does not block other checks");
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
