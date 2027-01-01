//! Bridges live `run.delegate` / `torcho dispatch` paths onto Slice 1's pure
//! `write_scope` placement and conflict-evaluation helpers and Slice 6's
//! `CoreStore::tx_shared_admission`.

use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::ClaimSnapshot;
use crate::orchestration::write_scope::{
    ClaimParticipant, ConflictPair, ConflictVerdict, KIND_WRITE_CONFLICT, PlacementDecision, PlacementRequest,
    ScopeEntry, decide_worktree_placement, evaluate_write_conflicts,
};
use crate::rpc::RpcError;

pub(in crate::api::orchestration) fn scopes_from_claim(claim: &ClaimSnapshot) -> Result<Vec<ScopeEntry>, RpcError> {
    let mut out = Vec::with_capacity(claim.files.len());
    for raw in &claim.files {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        out.push(ScopeEntry::from_raw(trimmed, trimmed.ends_with('/'))?);
    }
    Ok(out)
}

pub(in crate::api::orchestration) fn decide_delegate_placement(
    core: &CoreStore,
    caller_agent_uuid: Option<&str>,
    explicit_worktree_uuid: Option<&str>,
    target_agent: Option<&str>,
    is_fork: bool,
    is_execution: bool,
    claim: &ClaimSnapshot,
) -> Result<PlacementDecision, RpcError> {
    let parent_worktree_uuid = caller_agent_uuid
        .and_then(|id| core.state().agents.get(id))
        .and_then(|agent| agent.worktree_uuid.clone())
        .or_else(|| explicit_worktree_uuid.map(str::to_string))
        .unwrap_or_default();
    let target_agent_worktree_uuid = target_agent
        .and_then(|id| core.state().agents.get(id))
        .and_then(|agent| agent.worktree_uuid.clone());
    let has_declared_write_scope = !scopes_from_claim(claim)?.is_empty();
    decide_worktree_placement(&PlacementRequest {
        is_execution,
        has_declared_write_scope,
        is_fork,
        target_agent: target_agent.map(str::to_string),
        explicit_worktree_uuid: explicit_worktree_uuid.map(str::to_string),
        parent_worktree_uuid,
        target_agent_worktree_uuid,
    })
}

pub(in crate::api::orchestration) fn check_shared_claim_conflicts(
    core: &CoreStore,
    worktree_uuid: &str,
    generation: u64,
    node_uuid: &str,
    agent_handle: &str,
    scopes: &[ScopeEntry],
    force: bool,
    upstream_can_manage: bool,
) -> Result<Vec<ConflictPair>, RpcError> {
    let existing: Vec<ClaimParticipant> = core
        .task_write_claims()
        .values()
        .filter(|claim| {
            claim.node_uuid != node_uuid
                && claim.worktree_uuid == worktree_uuid
                && claim.worktree_generation == generation
        })
        .map(|claim| ClaimParticipant {
            task_id: claim.node_uuid.clone(),
            visible_handle: claim.visible_handle.clone(),
            worktree_uuid: claim.worktree_uuid.clone(),
            generation: claim.worktree_generation,
            scopes: claim.scopes.clone(),
            existing: true,
            force: false,
            upstream_can_manage: claim.upstream_can_manage,
            scope_state_unknown: claim.scope_state_unknown,
        })
        .collect();
    let incoming = [ClaimParticipant {
        task_id: node_uuid.to_string(),
        visible_handle: agent_handle.to_string(),
        worktree_uuid: worktree_uuid.to_string(),
        generation,
        scopes: scopes.to_vec(),
        existing: false,
        force,
        upstream_can_manage,
        scope_state_unknown: false,
    }];
    match evaluate_write_conflicts(&existing, &incoming) {
        ConflictVerdict::Admitted { approved_overlaps, .. } => Ok(approved_overlaps),
        ConflictVerdict::Rejected { conflicts, reason } => {
            let detail = conflicts
                .iter()
                .map(|p| {
                    let tag = if p.uncertain { " (uncertain)" } else { "" };
                    format!(
                        "{} vs {} @ {}[gen={}]: {}{tag}",
                        p.left_handle, p.right_handle, p.worktree_uuid, p.generation, p.intersection
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            Err(RpcError::new(
                KIND_WRITE_CONFLICT,
                format!("{reason}: {detail}"),
                "narrow write scopes, target a distinct exclusive worktree, or retry with authorized --force",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::{
        CoreStore, SharedAdmissionItem, SharedAdmissionTx, WorktreeRecord,
    };
    use crate::orchestration::run::ClaimScope;
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::session_root::KIND_PROTECTED_CHECKOUT;
    use crate::orchestration::write_scope::NotificationChannel;
    use std::collections::BTreeSet;
    use std::path::Path;
    use std::process::Command;

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = Command::new("git").args(args).current_dir(dir).output().expect("git runs");
        assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn init_git_repo_and_worktree(root: &Path, wt_name: &str, branch: &str) -> (std::path::PathBuf, std::path::PathBuf) {
        let repo = root.join("repo");
        let wt = root.join(wt_name);
        std::fs::create_dir_all(repo.join("src")).unwrap();
        git(&repo, &["init", "-q", "-b", "main", "."]);
        git(&repo, &["config", "user.email", "t@t.t"]);
        git(&repo, &["config", "user.name", "t"]);
        std::fs::write(repo.join("src/a"), "a\n").unwrap();
        std::fs::write(repo.join("src/ab"), "ab\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "init"]);
        git(&repo, &["worktree", "add", "-q", "-b", branch, &wt.display().to_string(), "main"]);
        (repo, wt)
    }

    fn mk_agent(id: &str, handle: &str, parent: Option<&str>, wt: Option<&str>) -> AgentRow {
        AgentRow {
            agent_uuid: id.into(),
            handle: handle.into(),
            display_name: handle.into(),
            revision: 0,
            state: AgentState::Ready,
            parent_agent_uuid: parent.map(str::to_string),
            worktree_uuid: wt.map(str::to_string),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        }
    }

    fn mk_node(id: &str) -> NodeRow {
        NodeRow {
            node_uuid: id.into(),
            handle: format!("node-{id}"),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state: NodeState::Ready,
            attempt: 0,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        }
    }

    fn claim(files: &[&str]) -> ClaimSnapshot {
        ClaimSnapshot {
            scope: if files.is_empty() { ClaimScope::Unscoped } else { ClaimScope::Proven },
            files: files.iter().map(|s| (*s).into()).collect(),
            resources: Vec::new(),
            position: None,
        }
    }

    #[test]
    fn placement_routes_missing_scope_to_exclusive_disjoint_to_shared_and_rejects_to_migration() {
        let root = std::env::temp_dir().join(format!("hc-placement-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let (repo, wt_shared) = init_git_repo_and_worktree(&root, "wt-shared", "feat/shared");
        let wt_other = root.join("wt-other");
        git(&repo, &["worktree", "add", "-q", "-b", "feat/other", &wt_other.display().to_string(), "main"]);
        let common = git(&repo, &["rev-parse", "--git-common-dir"]);

        let mut store = CoreStore::empty();
        for (id, path, branch, protected) in [
            ("wt-main", repo.display().to_string(), "main", true),
            ("wt-shared", wt_shared.display().to_string(), "feat/shared", false),
            ("wt-other", wt_other.display().to_string(), "feat/other", false),
        ] {
            store
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: id.into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path,
                    branch: branch.into(),
                    created_ms: 1,
                    common_dir: common.clone(),
                    name: id.into(),
                    machine_id: "m1".into(),
                    protected,
                    remote_identity: None,
                })
                .unwrap();
        }
        store.insert_agent(mk_agent("parent", "amber-owl", None, Some("wt-shared"))).unwrap();
        store.insert_agent(mk_agent("other", "cobalt-fox", Some("parent"), Some("wt-other"))).unwrap();

        assert_eq!(
            decide_delegate_placement(&store, Some("parent"), None, None, false, true, &claim(&[])).unwrap(),
            PlacementDecision::ExclusiveNewWorktree
        );
        assert_eq!(
            decide_delegate_placement(&store, Some("parent"), Some("wt-other"), None, false, true, &claim(&[])).unwrap(),
            PlacementDecision::ExclusiveExplicitWorktree { worktree_uuid: "wt-other".into() }
        );
        assert_eq!(
            decide_delegate_placement(&store, Some("parent"), None, None, false, true, &claim(&["src/a"])).unwrap(),
            PlacementDecision::ShareParentCheckout { worktree_uuid: "wt-shared".into() }
        );
        assert_eq!(
            decide_delegate_placement(&store, Some("parent"), None, None, true, false, &claim(&[])).unwrap(),
            PlacementDecision::ReadOnlySharedCheckout { worktree_uuid: "wt-shared".into() }
        );
        assert_eq!(
            decide_delegate_placement(&store, Some("parent"), Some("wt-shared"), Some("other"), false, true, &claim(&["src/a"]))
                .unwrap_err()
                .kind,
            "workspace_mismatch"
        );

        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn shared_checkout_conflict_retry_force_notifications_and_real_git_protection() {
        let root = std::env::temp_dir().join(format!("hc-shared-git-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let (repo, wt_shared) = init_git_repo_and_worktree(&root, "wt-shared", "feat/shared");
        let wt_excl = root.join("wt-excl");
        git(&repo, &["worktree", "add", "-q", "-b", "feat/excl", &wt_excl.display().to_string(), "main"]);
        let common = git(&repo, &["rev-parse", "--git-common-dir"]);

        let mut store = CoreStore::empty();
        for (id, path, branch, protected) in [
            ("wt-main", repo.display().to_string(), "main", true),
            ("wt-shared", wt_shared.display().to_string(), "feat/shared", false),
            ("wt-excl", wt_excl.display().to_string(), "feat/excl", false),
        ] {
            store
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: id.into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path,
                    branch: branch.into(),
                    created_ms: 1,
                    common_dir: common.clone(),
                    name: id.into(),
                    machine_id: "m1".into(),
                    protected,
                    remote_identity: None,
                })
                .unwrap();
        }
        store.insert_agent(mk_agent("a1", "amber-owl", None, Some("wt-shared"))).unwrap();
        store.insert_agent(mk_agent("a2", "cobalt-fox", None, Some("wt-shared"))).unwrap();
        store.insert_agent(mk_agent("a3", "silver-jay", None, Some("wt-excl"))).unwrap();
        store.insert_node(mk_node("n1")).unwrap();
        store.insert_node(mk_node("n2")).unwrap();
        store.insert_node(mk_node("n3")).unwrap();

        store
            .tx_shared_admission(SharedAdmissionTx {
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                approver: "coord".into(),
                items: vec![SharedAdmissionItem {
                    node_uuid: "n1".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a1".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-1".into(),
                    scopes: scopes_from_claim(&claim(&["src/"])).unwrap(),
                    force: false,
                    upstream_can_manage: true,
                    visible_handle: Some("amber-owl".into()),
                }],
            })
            .unwrap();

        let err = check_shared_claim_conflicts(
            &store,
            "wt-shared",
            1,
            "n2",
            "cobalt-fox",
            &scopes_from_claim(&claim(&["src/a"])).unwrap(),
            false,
            true,
        )
        .unwrap_err();
        assert_eq!(err.kind, KIND_WRITE_CONFLICT);
        assert!(err.message.contains("src/a") && err.message.contains("wt-shared"));

        let retry_excl = store
            .tx_shared_admission(SharedAdmissionTx {
                worktree_uuid: "wt-excl".into(),
                worktree_generation: 1,
                approver: "coord".into(),
                items: vec![SharedAdmissionItem {
                    node_uuid: "n3".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a3".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-3".into(),
                    scopes: scopes_from_claim(&claim(&["src/a"])).unwrap(),
                    force: false,
                    upstream_can_manage: true,
                    visible_handle: Some("silver-jay".into()),
                }],
            })
            .unwrap();
        assert!(retry_excl.approved_overlaps.is_empty());

        let forced = store
            .tx_shared_admission(SharedAdmissionTx {
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                approver: "coord".into(),
                items: vec![SharedAdmissionItem {
                    node_uuid: "n2".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a2".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-2".into(),
                    scopes: scopes_from_claim(&claim(&["src/a"])).unwrap(),
                    force: true,
                    upstream_can_manage: true,
                    visible_handle: Some("cobalt-fox".into()),
                }],
            })
            .unwrap();
        assert_eq!(forced.first_task_messages.len(), 1);
        assert_eq!(forced.first_task_messages[0].channel, NotificationChannel::FirstTaskMessage);
        assert_eq!(forced.steer_notifications.len(), 1);
        assert_eq!(forced.steer_notifications[0].recipient_task, "n1");

        let state_dir = root.join("state");
        store.save(&state_dir).unwrap();
        let mut reloaded = CoreStore::load(&state_dir).unwrap();
        assert!(reloaded.tx_release_task_write_claim("n2", false).unwrap().is_empty());
        assert!(reloaded.task_write_claim("n2").unwrap().scope_state_unknown);
        let rel = reloaded.tx_release_task_write_claim("n2", true).unwrap();
        assert_eq!(rel.len(), 1);
        assert_eq!(rel[0].recipient_task, "n1");
        assert!(reloaded.tx_release_task_write_claim("n2", true).unwrap().is_empty());

        assert_eq!(
            reloaded.tx_worktree_remove("wt-main", 1, &common).unwrap_err().kind,
            KIND_PROTECTED_CHECKOUT
        );
        assert_eq!(
            reloaded.tx_worktree_remove("wt-excl", 1, "/swapped/.git").unwrap_err().kind,
            "workspace_mismatch"
        );

        std::fs::remove_dir_all(root).unwrap();
    }
}
