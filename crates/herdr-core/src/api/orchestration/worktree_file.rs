//! RPC handlers for downward Worktree file grants/revocation and confined
//! Worktree file read/write reusing HC's `crate::files::{read, write}`.

use super::handles::{resolve_agent, resolve_node};
use super::{Ctx, blocking, from_afar};
use crate::api::types::{
    FileAt, FileReadParams, FileReadResult, FileResult, FileWriteParams, WorktreeFileGrantParams,
    WorktreeFileGrantResult, WorktreeFileReadParams, WorktreeFileRevokeParams, WorktreeFileRevokeResult,
    WorktreeFileWriteParams,
};
use crate::orchestration::core_store::{FileAccessOp, GrantWorktreeFileTx};
use crate::orchestration::identity;
use crate::orchestration::write_scope::KIND_FORCE_UNAUTHORIZED;
use crate::rpc::RpcError;
use std::path::{Component, Path, PathBuf};

fn require_coordinator(core: Ctx<'_>, token: Option<&str>) -> Result<(), RpcError> {
    if identity::coordinator(core, token) {
        return Ok(());
    }
    Err(RpcError::new(
        "role_denied",
        "this mutating orchestration method requires valid coordinator.token credentials",
        "pass --coordinator-token or run with TORCHO_COORDINATOR_TOKEN matching coordinator.token",
    ))
}

fn check_core_ready(st: &crate::runtime::State) -> Result<(), RpcError> {
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    Ok(())
}

/// Ensures every existing component of `rel_path` under `worktree_root` is a
/// non-symlink resolving strictly inside canonicalized `worktree_root`.
fn verify_confined_file_path(worktree_root: &Path, rel_path: &str) -> Result<PathBuf, RpcError> {
    let root = worktree_root.canonicalize().map_err(|e| {
        RpcError::new(
            KIND_FORCE_UNAUTHORIZED,
            format!("cannot resolve worktree root {}: {e}", worktree_root.display()),
            "ensure the bound worktree checkout exists on disk",
        )
    })?;
    let mut cursor = root.clone();
    for component in Path::new(rel_path).components() {
        let Component::Normal(seg) = component else {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!("worktree path {rel_path:?} contains invalid component"),
                "use plain relative path segments inside the worktree",
            ));
        };
        cursor.push(seg);
        if let Ok(meta) = std::fs::symlink_metadata(&cursor) {
            if meta.file_type().is_symlink() {
                return Err(RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!("linked path component {} cannot extend worktree file authority", cursor.display()),
                    "target real working files inside the worktree instead of symlinks",
                ));
            }
            let canon = cursor.canonicalize().map_err(|e| {
                RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!("cannot verify path {}: {e}", cursor.display()),
                    "ensure the target stays strictly inside the worktree",
                )
            })?;
            if !canon.starts_with(&root) {
                return Err(RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!("resolved path {} escapes worktree root {}", canon.display(), root.display()),
                    "target only working files inside the worktree",
                ));
            }
        }
    }
    Ok(root)
}

pub(in crate::api) async fn worktree_file_grant(
    core: Ctx<'_>,
    p: WorktreeFileGrantParams,
) -> Result<WorktreeFileGrantResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let grantor_agent_uuid = resolve_agent(&st.orchestration.core, &p.grantor_agent_uuid)?;
    let grantee_agent_uuid = resolve_agent(&st.orchestration.core, &p.grantee_agent_uuid)?;
    let grant = st.orchestration.core.tx_grant_worktree_file(GrantWorktreeFileTx {
        grant_id: p.grant_id,
        grantor_agent_uuid,
        grantee_agent_uuid,
        machine_id: p.machine_id,
        worktree_uuid: p.worktree_uuid,
        worktree_generation: p.worktree_generation,
        path: p.path,
        is_dir: p.is_dir,
        ops: p.ops,
        delegable: p.delegable,
        grantor_permissions: p.grantor_permissions,
        grantee_permissions: p.grantee_permissions,
        parent_sandboxed: p.parent_sandboxed,
        child_sandbox_policy: p.child_sandbox_policy,
        sandbox_policy_parse_ok: p.sandbox_policy_parse_ok,
        sandbox_platform_supported: p.sandbox_platform_supported,
    })?;
    st.orchestration.save_core_state()?;
    Ok(WorktreeFileGrantResult { grant })
}

pub(in crate::api) async fn worktree_file_revoke(
    core: Ctx<'_>,
    p: WorktreeFileRevokeParams,
) -> Result<WorktreeFileRevokeResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let grant = st.orchestration.core.tx_revoke_worktree_file_grant(&p.grant_id, p.sandbox_confirmed)?;
    st.orchestration.save_core_state()?;
    Ok(WorktreeFileRevokeResult { grant })
}

pub(in crate::api) async fn worktree_file_read(
    core: Ctx<'_>,
    p: WorktreeFileReadParams,
) -> Result<FileReadResult, RpcError> {
    let local_machine = core.core.info.id.clone();
    let remote = if from_afar(core) {
        None
    } else {
        let st = core.lock();
        check_core_ready(&st)?;
        st.orchestration.core.worktree(&p.worktree).and_then(|wt| {
            if wt.machine_id == local_machine {
                None
            } else {
                let machine = st
                    .machines
                    .iter()
                    .find(|m| m.id == wt.machine_id || m.name == wt.machine_id)
                    .cloned();
                Some((wt.machine_id.clone(), machine))
            }
        })
    };
    if let Some((target_id, machine)) = remote {
        let Some(machine) = machine else {
            return Err(RpcError::new(
                "machine_unknown",
                format!("worktree {} lives on remote machine {target_id}, which is not registered", p.worktree),
                "ensure the remote machine is joined and reachable before retrying",
            ));
        };
        let body = serde_json::to_value(&p).map_err(|e| RpcError::internal(e.to_string()))?;
        let reply = crate::remote::forward(core.core, &machine, "worktree.file_read", body).await?;
        return serde_json::from_value(reply).map_err(|e| RpcError::internal(e.to_string()));
    }
    let auth = {
        let st = core.lock();
        check_core_ready(&st)?;
        let caller_uuid = resolve_agent(&st.orchestration.core, &p.caller)?;
        let node_uuid = p.node_uuid.as_deref().map(|n| resolve_node(&st.orchestration.core, n)).transpose()?;
        st.orchestration.core.authorize_worktree_file_access(
            &caller_uuid,
            &p.worktree,
            &p.path,
            FileAccessOp::Read,
            node_uuid.as_deref(),
            &local_machine,
        )?
    };
    let root = verify_confined_file_path(Path::new(&auth.worktree_path), &auth.normalized_path)?;
    let afar = from_afar(core);
    let read_params = FileReadParams {
        at: FileAt { path: auth.normalized_path, cwd: Some(root.display().to_string()), on: None },
        offset: p.offset,
        limit: p.limit,
    };
    blocking(move || crate::files::read(read_params, afar)).await
}

pub(in crate::api) async fn worktree_file_write(
    core: Ctx<'_>,
    p: WorktreeFileWriteParams,
) -> Result<FileResult, RpcError> {
    let local_machine = core.core.info.id.clone();
    let remote = if from_afar(core) {
        None
    } else {
        let st = core.lock();
        check_core_ready(&st)?;
        st.orchestration.core.worktree(&p.worktree).and_then(|wt| {
            if wt.machine_id == local_machine {
                None
            } else {
                let machine = st
                    .machines
                    .iter()
                    .find(|m| m.id == wt.machine_id || m.name == wt.machine_id)
                    .cloned();
                Some((wt.machine_id.clone(), machine))
            }
        })
    };
    if let Some((target_id, machine)) = remote {
        let Some(machine) = machine else {
            return Err(RpcError::new(
                "machine_unknown",
                format!("worktree {} lives on remote machine {target_id}, which is not registered", p.worktree),
                "ensure the remote machine is joined and reachable before retrying",
            ));
        };
        let body = serde_json::to_value(&p).map_err(|e| RpcError::internal(e.to_string()))?;
        let reply = crate::remote::forward(core.core, &machine, "worktree.file_write", body).await?;
        return serde_json::from_value(reply).map_err(|e| RpcError::internal(e.to_string()));
    }
    let (auth, requester, verified_parent) = {
        let st = core.lock();
        check_core_ready(&st)?;
        let caller_uuid = resolve_agent(&st.orchestration.core, &p.caller)?;
        let node_uuid = p.node_uuid.as_deref().map(|n| resolve_node(&st.orchestration.core, n)).transpose()?;
        let auth = st.orchestration.core.authorize_worktree_file_access(
            &caller_uuid,
            &p.worktree,
            &p.path,
            FileAccessOp::Write,
            node_uuid.as_deref(),
            &local_machine,
        )?;
        let parent = st
            .orchestration
            .core
            .state()
            .agents
            .get(&caller_uuid)
            .and_then(|agent| agent.parent_agent_uuid.clone())
            .filter(|id| !id.trim().is_empty())
            .map(crate::orchestration::authority::Principal::Agent);
        (auth, crate::orchestration::authority::Principal::Agent(caller_uuid), parent)
    };
    let root = verify_confined_file_path(Path::new(&auth.worktree_path), &auth.normalized_path)?;
    enforce_file_write_policy(
        core,
        &auth,
        &requester,
        verified_parent.as_ref(),
        p.node_uuid.as_deref(),
        &p.data,
    )?;
    let afar = from_afar(core);
    let write_params = FileWriteParams {
        at: FileAt { path: auth.normalized_path, cwd: Some(root.display().to_string()), on: None },
        data: p.data,
    };
    blocking(move || crate::files::write(write_params, afar)).await
}

fn enforce_file_write_policy(
    core: Ctx<'_>,
    auth: &crate::orchestration::core_store::WorktreeFileAuthResult,
    requester: &crate::orchestration::authority::Principal,
    verified_parent: Option<&crate::orchestration::authority::Principal>,
    node_uuid: Option<&str>,
    data: &str,
) -> Result<(), RpcError> {
    use crate::orchestration::audit::AuthorityAuditEvent;
    use crate::orchestration::authority::{
        AuthorityDomain, KIND_NEEDS_AUTHORITY, POLICY_ACTION_FILE_WRITE, PolicyInput, evaluate_policy_input,
    };
    use crate::orchestration::run::authority_gate::{
        FileWritePolicyGateInput, GateActionOutcome, GateCheckInput, evaluate_file_write_with_policy_and_park,
    };

    let rules = crate::orchestration::config::load_policy_rules(
        core.paths.coordinator_token_path.parent(),
        Some(Path::new(&auth.worktree_path)),
    )?;
    if evaluate_policy_input(
        &rules.global,
        &rules.project,
        &PolicyInput::FileWrite { action: POLICY_ACTION_FILE_WRITE, path: &auth.normalized_path },
    )?
    .is_none()
    {
        return Ok(());
    }

    let now = crate::runtime::now_ms();
    let orch_dir = super::orch_dir(core);
    let mut file = crate::orchestration::persistence::load_authority(&orch_dir)?;
    let mut store = super::load_authority_store(&orch_dir)?;
    let params_digest =
        crate::orchestration::identity::hex_digest(format!("{}\0{data}", auth.normalized_path).as_bytes());
    let (node_id, return_point) = match node_uuid.filter(|id| !id.trim().is_empty()) {
        Some(id) => (id, "file_write"),
        None => ("", ""),
    };
    let request_id = format!("policy-write-{}-{}", auth.worktree_uuid, &params_digest[..params_digest.len().min(12)]);
    let result = evaluate_file_write_with_policy_and_park(
        &mut store,
        &FileWritePolicyGateInput {
            gate: GateCheckInput {
                node_id,
                return_point,
                requester,
                action: POLICY_ACTION_FILE_WRITE,
                scope: &auth.normalized_path,
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: &params_digest,
                policy_revision: 1,
                request_id: &request_id,
                request_expires_at_ms: now.saturating_add(3_600_000),
                parent_grant_id: None,
                now_ms: now,
            },
            action: POLICY_ACTION_FILE_WRITE,
            normalized_path: &auth.normalized_path,
            global_rules: &rules.global,
            project_rules: &rules.project,
            verified_parent,
        },
    )?;
    match result.outcome {
        GateActionOutcome::Allowed { grant_id, one_time_consumed } => {
            if one_time_consumed {
                if let Some(updated) = store.grant(&grant_id).cloned() {
                    file.grants.insert(grant_id.clone(), updated);
                }
                super::save_authority_file(&orch_dir, file)?;
                super::append_authority_audit(
                    &orch_dir,
                    &AuthorityAuditEvent::OneTimeGrantConsumed {
                        grant_id,
                        grantee: requester.clone(),
                        action: POLICY_ACTION_FILE_WRITE.into(),
                        scope: auth.normalized_path.clone(),
                        params_digest,
                        ms: now,
                    },
                )?;
            }
            Ok(())
        }
        GateActionOutcome::WaitingAuthority(wait) => {
            if let Some(req) = store.request(&wait.request_id).cloned() {
                file.pending_requests.insert(wait.request_id.clone(), req);
            }
            super::save_authority_file(&orch_dir, file)?;
            super::append_authority_audit(
                &orch_dir,
                &AuthorityAuditEvent::NeedsAuthoritySuspended {
                    node_id: wait.node_id.clone(),
                    requester: requester.clone(),
                    action: wait.action.clone(),
                    scope: wait.scope.clone(),
                    domain: wait.domain,
                    wait_owner: wait.wait_owner.clone(),
                    request_id: wait.request_id.clone(),
                    request_digest: wait.request_digest.clone(),
                    ms: now,
                },
            )?;
            let rule_detail = result
                .matched_rule
                .as_ref()
                .map(|rule| format!("policy rule {:?} ({}): {}", rule.name, rule.layer.name(), rule.reason))
                .unwrap_or_else(|| "policy approval required".into());
            Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("{rule_detail} (request_id={}, wait_owner={:?})", wait.request_id, wait.wait_owner),
                "approve with `torcho authority approve` before retrying this write",
            ))
        }
        GateActionOutcome::Denied { error } => {
            super::append_authority_audit(
                &orch_dir,
                &AuthorityAuditEvent::PermissionDenied {
                    principal: requester.clone(),
                    action: POLICY_ACTION_FILE_WRITE.into(),
                    scope: auth.normalized_path.clone(),
                    domain: AuthorityDomain::ProjectAuthority,
                    reason: error.message.clone(),
                    requestable: false,
                    ms: now,
                },
            )?;
            Err(error)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Call, CoreInfo};
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::{CoreStore, TaskWriteClaim, WorktreeRecord};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::session_root::KIND_PROTECTED_CHECKOUT;
    use crate::orchestration::write_scope::{KIND_INVALID_SCOPE, KIND_WRITE_CONFLICT, ScopeEntry};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use std::collections::BTreeSet;

    fn test_core(tag: &str, token: &str) -> (std::sync::Arc<Core>, PathBuf) {
        let root = std::env::temp_dir().join(format!("hc-wt-file-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(root.join("wt")).unwrap();
        std::fs::create_dir_all(root.join("wt-main")).unwrap();
        let token_path = root.join("torcho/coordinator.token");
        std::fs::create_dir_all(token_path.parent().unwrap()).unwrap();
        std::fs::write(&token_path, token).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let paths = Paths {
            coordinator_token_path: token_path,
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().unwrap();
        let core = Core::start(paths, CoreInfo { id: "m1".into(), name: "m1".into() }).unwrap();
        (core, root)
    }

    fn seed_agent(id: &str, handle: &str, parent: Option<&str>, wt: Option<&str>) -> AgentRow {
        AgentRow {
            agent_uuid: id.into(),
            handle: handle.into(),
            display_name: handle.into(),
            revision: 0,
            state: AgentState::Active,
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

    fn seed_node(id: &str) -> NodeRow {
        NodeRow {
            node_uuid: id.into(),
            handle: format!("node-{id}"),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 0,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        }
    }

    #[tokio::test]
    async fn worktree_file_grants_parent_access_metadata_and_symlink_guards_end_to_end() {
        let token = "bb".repeat(32);
        let (core, root) = test_core("e2e", &token);
        let wt_dir = root.join("wt");
        let main_dir = root.join("wt-main");
        let outside = root.join("outside.txt");
        std::fs::write(&outside, "secret-outside").unwrap();
        std::fs::create_dir_all(wt_dir.join("src")).unwrap();
        std::fs::write(wt_dir.join("src/lib.rs"), "line1\nline2\n").unwrap();
        std::fs::create_dir_all(wt_dir.join(".git")).unwrap();
        std::fs::write(wt_dir.join(".git/config"), "[core]").unwrap();
        std::fs::write(main_dir.join("README.md"), "main-doc").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&outside, wt_dir.join("link.txt")).unwrap();

        {
            let mut st = core.lock();
            st.orchestration
                .core
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: "wt-1".into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path: wt_dir.display().to_string(),
                    branch: "feat/a".into(),
                    created_ms: 1,
                    common_dir: wt_dir.join(".git").display().to_string(),
                    name: "wt-1".into(),
                    machine_id: "m1".into(),
                    protected: false,
                    remote_identity: None,
                })
                .unwrap();
            st.orchestration
                .core
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: "wt-main".into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path: main_dir.display().to_string(),
                    branch: "main".into(),
                    created_ms: 1,
                    common_dir: main_dir.join(".git").display().to_string(),
                    name: "wt-main".into(),
                    machine_id: "m1".into(),
                    protected: true,
                    remote_identity: None,
                })
                .unwrap();
            st.orchestration
                .core
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: "wt-remote".into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path: "/remote/wt".into(),
                    branch: "feat/r".into(),
                    created_ms: 1,
                    common_dir: "/remote/wt/.git".into(),
                    name: "wt-remote".into(),
                    machine_id: "remote-box".into(),
                    protected: false,
                    remote_identity: None,
                })
                .unwrap();
            st.orchestration.core.insert_agent(seed_agent("parent", "parent-a", None, Some("wt-main"))).unwrap();
            st.orchestration.core.insert_agent(seed_agent("child", "child-a", Some("parent"), Some("wt-1"))).unwrap();
            st.orchestration.core.insert_agent(seed_agent("stranger", "stranger-a", None, None)).unwrap();
            st.orchestration.core.insert_node(seed_node("n-child")).unwrap();
            st.orchestration.core.state_mut().task_write_claims.insert(
                "n-child".into(),
                TaskWriteClaim {
                    node_uuid: "n-child".into(),
                    agent_uuid: "child".into(),
                    visible_handle: "child-a".into(),
                    worktree_uuid: "wt-1".into(),
                    worktree_generation: 1,
                    scope_version: 1,
                    scopes: vec![ScopeEntry::File("src/lib.rs".into())],
                    upstream_can_manage: true,
                    scope_state_unknown: false,
                },
            );
            st.orchestration.save_core_state().unwrap();
        }
        let call = Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
        let ctx = &call;

        let read_parent = worktree_file_read(
            ctx,
            WorktreeFileReadParams {
                worktree: "wt-1".into(),
                path: "src/lib.rs".into(),
                caller: "parent-a".into(),
                offset: Some(1),
                limit: Some(1),
                node_uuid: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(read_parent.text, "line1\n");

        let write_conflict = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "src/lib.rs".into(),
                caller: "parent-a".into(),
                data: crate::put::encode(b"updated"),
                node_uuid: None,
            },
        )
        .await
        .err()
        .expect("write_conflict");
        assert_eq!(write_conflict.kind, KIND_WRITE_CONFLICT);

        let protected_err = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-main".into(),
                path: "README.md".into(),
                caller: "parent-a".into(),
                data: crate::put::encode(b"blocked"),
                node_uuid: None,
            },
        )
        .await
        .err()
        .expect("protected_err");
        assert_eq!(protected_err.kind, KIND_PROTECTED_CHECKOUT);

        let stranger_err = worktree_file_read(
            ctx,
            WorktreeFileReadParams {
                worktree: "wt-1".into(),
                path: "src/lib.rs".into(),
                caller: "stranger-a".into(),
                offset: None,
                limit: None,
                node_uuid: None,
            },
        )
        .await
        .err()
        .expect("stranger_err");
        assert_eq!(stranger_err.kind, KIND_FORCE_UNAUTHORIZED);

        let git_meta_err = worktree_file_read(
            ctx,
            WorktreeFileReadParams {
                worktree: "wt-1".into(),
                path: ".git/config".into(),
                caller: "child-a".into(),
                offset: None,
                limit: None,
                node_uuid: None,
            },
        )
        .await
        .err()
        .expect("git_meta_err");
        assert_eq!(git_meta_err.kind, KIND_FORCE_UNAUTHORIZED);

        let remote_err = worktree_file_read(
            ctx,
            WorktreeFileReadParams {
                worktree: "wt-remote".into(),
                path: "src/lib.rs".into(),
                caller: "parent-a".into(),
                offset: None,
                limit: None,
                node_uuid: None,
            },
        )
        .await
        .err()
        .expect("remote_err");
        assert_eq!(remote_err.kind, "machine_unknown");

        #[cfg(unix)]
        {
            let link_err = worktree_file_read(
                ctx,
                WorktreeFileReadParams {
                    worktree: "wt-1".into(),
                    path: "link.txt".into(),
                    caller: "child-a".into(),
                    offset: None,
                    limit: None,
                    node_uuid: None,
                },
            )
            .await
            .err()
            .expect("link_err");
            assert_eq!(link_err.kind, KIND_FORCE_UNAUTHORIZED);

            let link_write_err = worktree_file_write(
                ctx,
                WorktreeFileWriteParams {
                    worktree: "wt-1".into(),
                    path: "link.txt".into(),
                    caller: "child-a".into(),
                    data: crate::put::encode(b"overwrite"),
                    node_uuid: Some("n-child".into()),
                },
            )
            .await
            .err()
            .expect("link_write_err");
            assert_eq!(link_write_err.kind, KIND_FORCE_UNAUTHORIZED);
            assert_eq!(std::fs::read_to_string(&outside).unwrap(), "secret-outside");
        }

        {
            let mut st = core.lock();
            st.orchestration.core.tx_release_task_write_claim("n-child", true).unwrap();
            st.orchestration.save_core_state().unwrap();
        }
        let wrote = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "src/lib.rs".into(),
                caller: "parent-a".into(),
                data: crate::put::encode(b"after-release"),
                node_uuid: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(wrote.bytes, 13);
        assert_eq!(std::fs::read_to_string(wt_dir.join("src/lib.rs")).unwrap(), "after-release");

        let bad_subset = worktree_file_grant(
            ctx,
            WorktreeFileGrantParams {
                grant_id: "g-bad".into(),
                grantor_agent_uuid: "parent".into(),
                grantee_agent_uuid: "child".into(),
                machine_id: "m1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                path: "src/".into(),
                is_dir: true,
                ops: vec![FileAccessOp::Read],
                delegable: false,
                grantor_permissions: BTreeSet::from(["read".into()]),
                grantee_permissions: BTreeSet::from(["read".into()]),
                parent_sandboxed: false,
                child_sandbox_policy: None,
                sandbox_policy_parse_ok: true,
                sandbox_platform_supported: true,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(bad_subset.kind, KIND_FORCE_UNAUTHORIZED);

        let no_sandbox = worktree_file_grant(
            ctx,
            WorktreeFileGrantParams {
                grant_id: "g-sb".into(),
                grantor_agent_uuid: "parent".into(),
                grantee_agent_uuid: "child".into(),
                machine_id: "m1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                path: "src/".into(),
                is_dir: true,
                ops: vec![FileAccessOp::Read],
                delegable: false,
                grantor_permissions: BTreeSet::from(["read".into(), "write".into()]),
                grantee_permissions: BTreeSet::from(["read".into()]),
                parent_sandboxed: true,
                child_sandbox_policy: None,
                sandbox_policy_parse_ok: false,
                sandbox_platform_supported: false,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(no_sandbox.kind, KIND_FORCE_UNAUTHORIZED);

        let granted = worktree_file_grant(
            ctx,
            WorktreeFileGrantParams {
                grant_id: "g-ok".into(),
                grantor_agent_uuid: "parent".into(),
                grantee_agent_uuid: "child".into(),
                machine_id: "m1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                path: "src/".into(),
                is_dir: true,
                ops: vec![FileAccessOp::Read],
                delegable: false,
                grantor_permissions: BTreeSet::from(["read".into(), "write".into()]),
                grantee_permissions: BTreeSet::from(["read".into()]),
                parent_sandboxed: true,
                child_sandbox_policy: Some("restricted".into()),
                sandbox_policy_parse_ok: true,
                sandbox_platform_supported: true,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert!(granted.grant.active);

        let unconfirmed_revoke = worktree_file_revoke(
            ctx,
            WorktreeFileRevokeParams {
                grant_id: "g-ok".into(),
                sandbox_confirmed: false,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(unconfirmed_revoke.kind, KIND_FORCE_UNAUTHORIZED);

        let revoked = worktree_file_revoke(
            ctx,
            WorktreeFileRevokeParams {
                grant_id: "g-ok".into(),
                sandbox_confirmed: true,
                coordinator_token: Some(token),
            },
        )
        .await
        .unwrap();
        assert!(!revoked.grant.active);

        let reloaded = CoreStore::load(&root.join("state/orchestration")).unwrap();
        assert_eq!(reloaded.worktree_file_grants().len(), 1);
        assert!(!reloaded.worktree_file_grants()[0].active);

        drop(core);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn worktree_file_write_policy_escalates_critical_paths_and_prevents_weakening() {
        use crate::orchestration::authority::{
            AuthorityDomain, GrantStatus, KIND_NEEDS_AUTHORITY, KIND_PERMISSION_DENIED, POLICY_ACTION_FILE_WRITE,
            PermissionGrant, PermissionRule, PermissionTier, Principal,
        };

        let token = "cc".repeat(32);
        let (core, root) = test_core("policy-write", &token);
        let wt_dir = root.join("wt");
        std::fs::create_dir_all(wt_dir.join("infra/prod")).unwrap();
        std::fs::create_dir_all(wt_dir.join("migrations")).unwrap();
        std::fs::create_dir_all(wt_dir.join("docs/infra")).unwrap();
        std::fs::create_dir_all(wt_dir.join(".git")).unwrap();
        std::fs::create_dir_all(wt_dir.join(".torcho/config")).unwrap();
        std::fs::write(wt_dir.join("infra/prod/settings.toml"), "orig-infra").unwrap();
        std::fs::write(wt_dir.join("migrations/001.sql"), "orig-sql").unwrap();
        std::fs::write(wt_dir.join("docs/infra/guide.org"), "orig-doc").unwrap();
        std::fs::write(root.join("outside.txt"), "outside").unwrap();

        let make_grant = |id: &str, grantee: Principal| PermissionGrant {
            grant_id: id.into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee,
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new(POLICY_ACTION_FILE_WRITE, "*", PermissionTier::Allow)],
            expires_at_ms: None,
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        };
        let orch_dir = root.join("state/orchestration");
        let mut auth_file = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
        auth_file.grants.insert("g-child".into(), make_grant("g-child", Principal::Agent("child".into())));
        auth_file.grants.insert("g-parent".into(), make_grant("g-parent", Principal::Agent("parent".into())));
        super::super::save_authority_file(&orch_dir, auth_file).unwrap();

        std::fs::write(
            wt_dir.join(".torcho/config/policy.yaml"),
            concat!(
                "rules:\n",
                "  - name: critical-path-escalate\n",
                "    when:\n",
                "      action: file.write\n",
                "      path_glob: [\"infra/**\", \"migrations/**\"]\n",
                "    effect: escalate_parent\n",
                "    reason: \"critical dir requires parent\"\n",
            ),
        )
        .unwrap();

        {
            let mut st = core.lock();
            st.orchestration
                .core
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: "wt-1".into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path: wt_dir.display().to_string(),
                    branch: "feat/policy".into(),
                    created_ms: 1,
                    common_dir: wt_dir.join(".git").display().to_string(),
                    name: "wt-1".into(),
                    machine_id: "m1".into(),
                    protected: false,
                    remote_identity: None,
                })
                .unwrap();
            st.orchestration.core.insert_agent(seed_agent("parent", "parent-a", None, None)).unwrap();
            st.orchestration.core.insert_agent(seed_agent("child", "child-a", Some("parent"), Some("wt-1"))).unwrap();
            st.orchestration.core.insert_node(seed_node("n-child")).unwrap();
            st.orchestration.save_core_state().unwrap();
        }
        let call = Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
        let ctx = &call;

        for path in ["infra/prod/settings.toml", "migrations/001.sql"] {
            let err = worktree_file_write(
                ctx,
                WorktreeFileWriteParams {
                    worktree: "wt-1".into(),
                    path: path.into(),
                    caller: "child-a".into(),
                    data: crate::put::encode(b"mutated"),
                    node_uuid: Some("n-child".into()),
                },
            )
            .await
            .unwrap_err();
            assert_eq!(err.kind, KIND_NEEDS_AUTHORITY, "{path}: {err:?}");
            assert!(err.message.contains("critical-path-escalate"), "{}", err.message);
        }
        assert_eq!(std::fs::read_to_string(wt_dir.join("infra/prod/settings.toml")).unwrap(), "orig-infra");
        assert_eq!(std::fs::read_to_string(wt_dir.join("migrations/001.sql")).unwrap(), "orig-sql");
        let saved = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
        assert_eq!(saved.pending_requests.len(), 2);
        assert!(saved.pending_requests.values().all(|r| r.wait_owner == Some(Principal::Agent("parent".into()))));

        let doc = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "docs/infra/guide.org".into(),
                caller: "child-a".into(),
                data: crate::put::encode(b"updated-doc"),
                node_uuid: Some("n-child".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(doc.bytes, 11);
        assert_eq!(std::fs::read_to_string(wt_dir.join("docs/infra/guide.org")).unwrap(), "updated-doc");

        let read_infra = worktree_file_read(
            ctx,
            WorktreeFileReadParams {
                worktree: "wt-1".into(),
                path: "infra/prod/settings.toml".into(),
                caller: "child-a".into(),
                offset: None,
                limit: None,
                node_uuid: Some("n-child".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(read_infra.text, "orig-infra");

        let no_node = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "infra/prod/settings.toml".into(),
                caller: "child-a".into(),
                data: crate::put::encode(b"no-node"),
                node_uuid: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(no_node.kind, KIND_PERMISSION_DENIED);
        assert_eq!(std::fs::read_to_string(wt_dir.join("infra/prod/settings.toml")).unwrap(), "orig-infra");

        std::fs::write(
            root.join("torcho/policy.yaml"),
            concat!(
                "rules:\n",
                "  - name: critical-path-escalate\n",
                "    when:\n",
                "      action: file.write\n",
                "      path_glob: [\"infra/**\"]\n",
                "    effect: deny\n",
                "    reason: \"global deny wins\"\n",
            ),
        )
        .unwrap();
        let denied = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "infra/prod/settings.toml".into(),
                caller: "child-a".into(),
                data: crate::put::encode(b"blocked"),
                node_uuid: Some("n-child".into()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(denied.kind, KIND_PERMISSION_DENIED);
        assert!(denied.message.contains("global deny wins"), "{}", denied.message);
        assert_eq!(std::fs::read_to_string(wt_dir.join("infra/prod/settings.toml")).unwrap(), "orig-infra");
        let after_deny = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
        assert_eq!(after_deny.pending_requests.len(), 2);

        let escape_err = worktree_file_write(
            ctx,
            WorktreeFileWriteParams {
                worktree: "wt-1".into(),
                path: "../outside.txt".into(),
                caller: "child-a".into(),
                data: crate::put::encode(b"escape"),
                node_uuid: Some("n-child".into()),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(escape_err.kind, KIND_INVALID_SCOPE);
        assert_eq!(std::fs::read_to_string(root.join("outside.txt")).unwrap(), "outside");

        drop(core);
        std::fs::remove_dir_all(root).unwrap();
    }
}
