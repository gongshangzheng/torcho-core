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
    let auth = {
        let st = core.lock();
        check_core_ready(&st)?;
        let caller_uuid = resolve_agent(&st.orchestration.core, &p.caller)?;
        let node_uuid = p.node_uuid.as_deref().map(|n| resolve_node(&st.orchestration.core, n)).transpose()?;
        st.orchestration.core.authorize_worktree_file_access(
            &caller_uuid,
            &p.worktree,
            &p.path,
            FileAccessOp::Write,
            node_uuid.as_deref(),
            &local_machine,
        )?
    };
    let root = verify_confined_file_path(Path::new(&auth.worktree_path), &auth.normalized_path)?;
    let afar = from_afar(core);
    let write_params = FileWriteParams {
        at: FileAt { path: auth.normalized_path, cwd: Some(root.display().to_string()), on: None },
        data: p.data,
    };
    blocking(move || crate::files::write(write_params, afar)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Call, CoreInfo};
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::{CoreStore, TaskWriteClaim, WorktreeRecord};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::session_root::KIND_PROTECTED_CHECKOUT;
    use crate::orchestration::write_scope::{KIND_WRITE_CONFLICT, ScopeEntry};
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
}
