//! RPC handlers for shared-checkout task write-domain admission,
//! `WriteScopeRequest` queuing/approval/confirm/refuse, and per-Change personal
//! work directories backed directly by `CoreStore` v6.

use super::Ctx;
use super::handles::{resolve_agent, resolve_node};
use crate::api::types::{
    DispatchReleaseClaimParams, DispatchReleaseClaimResult, DispatchSharedAdmitParams, DispatchSharedAdmitResult,
    SessionPersonalDirParams, SessionPersonalDirResult, WriteScopeRequestApproveParams,
    WriteScopeRequestApproveResult, WriteScopeRequestConfirmParams, WriteScopeRequestConfirmResult,
    WriteScopeRequestRefuseParams, WriteScopeRequestRefuseResult, WriteScopeRequestSubmitParams,
    WriteScopeRequestSubmitResult,
};
use crate::orchestration::core_store::{
    ApproveWriteScopeRequestTx, QueueWriteScopeRequestTx, SharedAdmissionItem, SharedAdmissionTx,
};
use crate::orchestration::session_root::{KIND_PERSONAL_DIR_DENIED, personal_work_dir, validate_personal_access};
use crate::rpc::RpcError;
use std::path::{Component, Path};

fn check_core_ready(st: &crate::runtime::State) -> Result<(), RpcError> {
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    Ok(())
}

fn ensure_confined_dir(worktree_root: &Path, relative_dir: &str) -> Result<(), RpcError> {
    let root = worktree_root.canonicalize().map_err(|e| {
        RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("cannot resolve worktree root {}: {e}", worktree_root.display()),
            "ensure the bound worktree directory exists on disk",
        )
    })?;
    let mut cursor = root.clone();
    for component in Path::new(relative_dir).components() {
        let Component::Normal(seg) = component else {
            return Err(RpcError::new(
                KIND_PERSONAL_DIR_DENIED,
                format!("personal directory {relative_dir:?} contains invalid path component"),
                "use plain relative directory segments inside the worktree",
            ));
        };
        cursor.push(seg);
        if cursor.exists() || std::fs::symlink_metadata(&cursor).is_ok() {
            let meta = std::fs::symlink_metadata(&cursor).map_err(|e| {
                RpcError::new(
                    KIND_PERSONAL_DIR_DENIED,
                    format!("cannot inspect {}: {e}", cursor.display()),
                    "ensure the personal work directory path is accessible",
                )
            })?;
            if meta.file_type().is_symlink() {
                return Err(RpcError::new(
                    KIND_PERSONAL_DIR_DENIED,
                    format!("symlink component {} is forbidden in personal work directory path", cursor.display()),
                    "remove symlinks along <change>/workspace/<agent-handle>/",
                ));
            }
            let canon = cursor.canonicalize().map_err(|e| {
                RpcError::new(
                    KIND_PERSONAL_DIR_DENIED,
                    format!("cannot canonicalize {}: {e}", cursor.display()),
                    "ensure the personal work directory resolves inside the worktree",
                )
            })?;
            if !canon.starts_with(&root) {
                return Err(RpcError::new(
                    KIND_PERSONAL_DIR_DENIED,
                    format!("personal work directory {} escapes worktree root {}", canon.display(), root.display()),
                    "keep personal work directories strictly inside the bound worktree",
                ));
            }
        }
    }
    std::fs::create_dir_all(&cursor).map_err(|e| {
        RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("cannot create personal work directory {}: {e}", cursor.display()),
            "check worktree permissions and retry",
        )
    })?;
    let final_canon = cursor.canonicalize().map_err(|e| {
        RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("cannot verify created personal work directory {}: {e}", cursor.display()),
            "check worktree permissions and retry",
        )
    })?;
    if !final_canon.starts_with(&root) {
        return Err(RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("created personal work directory {} escapes worktree root {}", final_canon.display(), root.display()),
            "keep personal work directories strictly inside the bound worktree",
        ));
    }
    Ok(())
}

pub(in crate::api) async fn dispatch_shared_admit(
    core: Ctx<'_>,
    p: DispatchSharedAdmitParams,
) -> Result<DispatchSharedAdmitResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:dispatch_shared_admit")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let mut items = Vec::with_capacity(p.items.len());
    for item in p.items {
        let node_uuid = resolve_node(&st.orchestration.core, &item.node_uuid)?;
        let agent_uuid = resolve_agent(&st.reg, &st.orchestration.core, &item.agent_uuid)?;
        let visible_handle = st
            .orchestration
            .core
            .state()
            .agents
            .get(&agent_uuid)
            .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent));
        items.push(SharedAdmissionItem {
            node_uuid,
            expected_node_revision: item.expected_node_revision,
            agent_uuid,
            expected_agent_revision: item.expected_agent_revision,
            admission_id: item.admission_id,
            scopes: item.scopes,
            force: item.force,
            upstream_can_manage: item.upstream_can_manage,
            visible_handle,
        });
    }
    let receipt = st.orchestration.core.tx_shared_admission(SharedAdmissionTx {
        worktree_uuid: p.worktree_uuid,
        worktree_generation: p.worktree_generation,
        approver: p.approver,
        items,
    })?;
    st.orchestration.save_core_state()?;
    Ok(DispatchSharedAdmitResult {
        approved_overlaps: receipt.approved_overlaps,
        first_task_messages: receipt.first_task_messages,
        steer_notifications: receipt.steer_notifications,
        node_revisions: receipt.node_revisions,
        agent_revisions: receipt.agent_revisions,
    })
}

pub(in crate::api) async fn dispatch_release_claim(
    core: Ctx<'_>,
    p: DispatchReleaseClaimParams,
) -> Result<DispatchReleaseClaimResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:dispatch_release_claim")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let released_notifications = st.orchestration.core.tx_release_task_write_claim(&node_uuid, p.confirmed_stopped)?;
    let retained_unknown =
        st.orchestration.core.task_write_claim(&node_uuid).is_some_and(|claim| claim.scope_state_unknown);
    st.orchestration.save_core_state()?;
    Ok(DispatchReleaseClaimResult { released_notifications, retained_unknown })
}

pub(in crate::api) async fn authority_write_scope_request(
    core: Ctx<'_>,
    p: WriteScopeRequestSubmitParams,
) -> Result<WriteScopeRequestSubmitResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:authority_write_scope_request")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let requester_agent_uuid = resolve_agent(&st.reg, &st.orchestration.core, &p.requester_agent_uuid)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let approver_agent_uuid =
        p.approver_agent_uuid.as_deref().map(|id| resolve_agent(&st.reg, &st.orchestration.core, id)).transpose()?;
    let approver_waiting_on_requester = p
        .approver_waiting_on_requester
        .as_deref()
        .map(|id| resolve_node(&st.orchestration.core, id))
        .transpose()?;
    let receipt = st.orchestration.core.tx_queue_write_scope_request(QueueWriteScopeRequestTx {
        request_id: p.request_id,
        requester_agent_uuid,
        node_uuid,
        worktree_uuid: p.worktree_uuid,
        worktree_generation: p.worktree_generation,
        scope_version: p.scope_version,
        permission_epoch: p.permission_epoch,
        delta_digest: p.delta_digest,
        requested_scopes: p.requested_scopes,
        approver_agent_uuid,
        approver_waiting_on_requester,
    })?;
    st.orchestration.save_core_state()?;
    Ok(WriteScopeRequestSubmitResult {
        record: receipt.record,
        reused: receipt.reused,
        queued_decision_node: receipt.queued_decision_node,
    })
}

pub(in crate::api) async fn authority_write_scope_approve(
    core: Ctx<'_>,
    p: WriteScopeRequestApproveParams,
) -> Result<WriteScopeRequestApproveResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:authority_write_scope_approve")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let requester_handle = st
        .orchestration
        .core
        .write_scope_request(&p.request_id)
        .and_then(|req| st.orchestration.core.state().agents.get(&req.requester_agent_uuid))
        .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent));
    let receipt = st.orchestration.core.tx_approve_write_scope_request(ApproveWriteScopeRequestTx {
        request_id: p.request_id,
        expected_revision: p.expected_revision,
        approver: p.approver,
        force: p.force,
        upstream_can_manage: p.upstream_can_manage,
        requester_handle,
    })?;
    st.orchestration.save_core_state()?;
    Ok(WriteScopeRequestApproveResult { record: receipt.record, approved_overlaps: receipt.approved_overlaps })
}

pub(in crate::api) async fn authority_write_scope_confirm(
    core: Ctx<'_>,
    p: WriteScopeRequestConfirmParams,
) -> Result<WriteScopeRequestConfirmResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:authority_write_scope_confirm")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let requester_handle = st
        .orchestration
        .core
        .write_scope_request(&p.request_id)
        .and_then(|req| st.orchestration.core.state().agents.get(&req.requester_agent_uuid))
        .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent));
    let (record, steer_notifications) = st.orchestration.core.tx_confirm_write_scope_request(
        &p.request_id,
        p.expected_revision,
        p.sandbox_confirmed_and_current,
        requester_handle.as_deref(),
    )?;
    st.orchestration.save_core_state()?;
    Ok(WriteScopeRequestConfirmResult { record, steer_notifications })
}

pub(in crate::api) async fn authority_write_scope_refuse(
    core: Ctx<'_>,
    p: WriteScopeRequestRefuseParams,
) -> Result<WriteScopeRequestRefuseResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:authority_write_scope_refuse")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let record = st.orchestration.core.tx_refuse_write_scope_request(&p.request_id, p.expected_revision, p.reason)?;
    st.orchestration.save_core_state()?;
    Ok(WriteScopeRequestRefuseResult { record })
}

pub(in crate::api) async fn session_personal_dir(
    core: Ctx<'_>,
    p: SessionPersonalDirParams,
) -> Result<SessionPersonalDirResult, RpcError> {
    if p.create {
        super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:session_personal_dir")?;
    }
    let (agent_uuid, agent_handle, change, relative_dir, validated_path, worktree_path) = {
        let st = core.lock();
        check_core_ready(&st)?;
        let agent_uuid = resolve_agent(&st.reg, &st.orchestration.core, &p.agent_uuid)?;
        let agent = &st.orchestration.core.state().agents[&agent_uuid];
        let agent_handle = super::handles::bound_agent_label(&st.reg.terminals, agent).ok_or_else(|| {
            RpcError::new(
                KIND_PERSONAL_DIR_DENIED,
                format!("agent {agent_uuid} has no bound child terminal label"),
                "bind a child terminal label before requesting personal directory",
            )
        })?;
        let relative_dir = personal_work_dir(p.change.as_deref(), &agent_handle)?;
        let change = p.change.as_deref().expect("validated by personal_work_dir").trim().to_string();
        let validated_path = p
            .path
            .as_deref()
            .map(|raw| validate_personal_access(Some(&change), &agent_handle, raw))
            .transpose()?;
        let worktree_path = if p.create {
            let wt_uuid = agent.worktree_uuid.as_deref().ok_or_else(|| {
                RpcError::new(
                    KIND_PERSONAL_DIR_DENIED,
                    format!("agent {agent_handle} has no bound worktree for personal directory creation"),
                    "bind the agent to a worktree before creating its personal directory",
                )
            })?;
            let wt = st.orchestration.core.worktree(wt_uuid).ok_or_else(|| {
                RpcError::new(
                    "not_found",
                    format!("bound worktree {wt_uuid} not found"),
                    "verify the agent's worktree binding in core-state.json",
                )
            })?;
            Some(std::path::PathBuf::from(&wt.path))
        } else {
            None
        };
        (agent_uuid, agent_handle, change, relative_dir, validated_path, worktree_path)
    };
    let created = if let Some(wt_path) = worktree_path {
        ensure_confined_dir(&wt_path, &relative_dir)?;
        true
    } else {
        false
    };
    Ok(SessionPersonalDirResult { agent_uuid, agent_handle, change, relative_dir, validated_path, created })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Call, CoreInfo};
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::WorktreeRecord;
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::write_scope::{ScopeEntry, WriteScopeRequestState};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    fn test_core(tag: &str, token: &str) -> (std::sync::Arc<Core>, PathBuf) {
        let root = std::env::temp_dir().join(format!("hc-shared-scope-api-{tag}-{}", crate::platform::random_hex()));
        let wt_dir = root.join("wt");
        std::fs::create_dir_all(&wt_dir).unwrap();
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

    fn seed_agent(id: &str, handle: &str, parent: Option<&str>, wt: &str) -> AgentRow {
        AgentRow {
            agent_uuid: id.into(),
            handle: handle.into(),
            display_name: handle.into(),
            revision: 0,
            state: AgentState::Ready,
            parent_agent_uuid: parent.map(str::to_string),
            worktree_uuid: Some(wt.into()),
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

    fn seed_node(id: &str, state: NodeState) -> NodeRow {
        NodeRow {
            node_uuid: id.into(),
            handle: format!("node-{id}"),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state,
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
    async fn shared_scope_and_personal_dir_rpcs_enforce_auth_persist_and_reject_symlink_escape() {
        let token = "aa".repeat(32);
        let (core, root) = test_core("rpc", &token);
        let wt_dir = root.join("wt");
        let outside = root.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        {
            let mut st = core.lock();
            st.orchestration
                .core
                .insert_worktree(WorktreeRecord {
                    worktree_uuid: "wt-1".into(),
                    generation: 1,
                    repo_id: "repo-1".into(),
                    path: wt_dir.display().to_string(),
                    branch: "main".into(),
                    created_ms: 1,
                    common_dir: wt_dir.join(".git").display().to_string(),
                    name: "wt-1".into(),
                    machine_id: "m1".into(),
                    protected: false,
                    remote_identity: None,
                })
                .unwrap();
            st.orchestration.core.insert_agent(seed_agent("a1", "amber-owl", None, "wt-1")).unwrap();
            st.orchestration.core.insert_agent(seed_agent("a2", "cobalt-fox", Some("a1"), "wt-1")).unwrap();
            for (agent_uuid, label) in [("a1", "amber-owl"), ("a2", "cobalt-fox")] {
                let term_id = st
                    .reg
                    .create(
                        crate::terminals::NewTerminal {
                            argv: vec!["true".into()],
                            cwd: wt_dir.display().to_string(),
                            ..Default::default()
                        },
                        1,
                    )
                    .unwrap();
                let addr = st.reg.terminals.get(&term_id).unwrap().address.clone();
                st.orchestration.core.state_mut().agents.get_mut(agent_uuid).unwrap().terminal_address = Some(addr);
                st.reg
                    .assign_terminal_label(
                        term_id,
                        crate::terminals::CHILD_LABEL_SPACE,
                        Some(label),
                        crate::terminals::LabelSource::Dispatch,
                        Some(agent_uuid),
                    )
                    .unwrap();
            }
            st.orchestration.core.insert_node(seed_node("n1", NodeState::Ready)).unwrap();
            st.orchestration.core.insert_node(seed_node("n2", NodeState::Ready)).unwrap();
            st.orchestration.save_core_state().unwrap();
        }
        let call = Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
        let ctx = &call;

        let denied = dispatch_shared_admit(
            ctx,
            DispatchSharedAdmitParams {
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                approver: "coord".into(),
                items: Vec::new(),
                coordinator_token: Some("ff".repeat(32)),
            },
        )
        .await
        .unwrap_err();
        assert_eq!(denied.kind, "role_denied");

        let admitted = dispatch_shared_admit(
            ctx,
            DispatchSharedAdmitParams {
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                approver: "coord".into(),
                items: vec![
                    crate::api::types::SharedAdmissionItemParam {
                        node_uuid: "n1".into(),
                        expected_node_revision: 0,
                        agent_uuid: "a1".into(),
                        expected_agent_revision: 0,
                        admission_id: "adm-1".into(),
                        scopes: vec![ScopeEntry::File("src/a".into())],
                        force: false,
                        upstream_can_manage: true,
                    },
                    crate::api::types::SharedAdmissionItemParam {
                        node_uuid: "n2".into(),
                        expected_node_revision: 0,
                        agent_uuid: "a2".into(),
                        expected_agent_revision: 0,
                        admission_id: "adm-2".into(),
                        scopes: vec![ScopeEntry::File("src/ab".into())],
                        force: false,
                        upstream_can_manage: true,
                    },
                ],
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert!(admitted.approved_overlaps.is_empty());
        assert_eq!(core.lock().orchestration.core.task_write_claim("n1").unwrap().visible_handle, "amber-owl");
        assert_eq!(core.lock().orchestration.core.task_write_claim("n2").unwrap().visible_handle, "cobalt-fox");

        {
            let mut st = core.lock();
            st.orchestration
                .core
                .tx_dispatch_start(crate::orchestration::core_store::DispatchStartTx {
                    node_uuid: "n2".into(),
                    expected_node_revision: 1,
                    agent_uuid: "a2".into(),
                    expected_agent_revision: 1,
                    admission_id: "adm-2".into(),
                })
                .unwrap();
            st.orchestration.save_core_state().unwrap();
        }

        let submitted = authority_write_scope_request(
            ctx,
            WriteScopeRequestSubmitParams {
                request_id: "wsr-rpc-1".into(),
                requester_agent_uuid: "a2".into(),
                node_uuid: "n2".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                scope_version: 1,
                permission_epoch: 0,
                delta_digest: "d1".into(),
                requested_scopes: vec![ScopeEntry::File("tests/ab.rs".into())],
                approver_agent_uuid: None,
                approver_waiting_on_requester: None,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert_eq!(submitted.record.state, WriteScopeRequestState::Pending);

        let approved = authority_write_scope_approve(
            ctx,
            WriteScopeRequestApproveParams {
                request_id: "wsr-rpc-1".into(),
                expected_revision: 0,
                approver: "coord".into(),
                force: false,
                upstream_can_manage: true,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert_eq!(approved.record.state, WriteScopeRequestState::Applying);

        let confirmed = authority_write_scope_confirm(
            ctx,
            WriteScopeRequestConfirmParams {
                request_id: "wsr-rpc-1".into(),
                expected_revision: 1,
                sandbox_confirmed_and_current: true,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert_eq!(confirmed.record.state, WriteScopeRequestState::Applied);

        let personal = session_personal_dir(
            ctx,
            SessionPersonalDirParams {
                agent_uuid: "amber-owl".into(),
                change: Some("chg-1".into()),
                path: Some("chg-1/workspace/amber-owl/notes.md".into()),
                create: true,
                coordinator_token: Some(token.clone()),
            },
        )
        .await
        .unwrap();
        assert!(personal.created);
        assert_eq!(personal.relative_dir, "chg-1/workspace/amber-owl");
        assert!(wt_dir.join("chg-1/workspace/amber-owl").is_dir());

        let escape = session_personal_dir(
            ctx,
            SessionPersonalDirParams {
                agent_uuid: "a1".into(),
                change: Some("chg-1".into()),
                path: Some("chg-1/workspace/cobalt-fox/notes.md".into()),
                create: false,
                coordinator_token: None,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(escape.kind, KIND_PERSONAL_DIR_DENIED);

        #[cfg(unix)]
        {
            std::fs::create_dir_all(wt_dir.join("chg-1/workspace")).unwrap();
            std::os::unix::fs::symlink(&outside, wt_dir.join("chg-1/workspace/cobalt-fox")).unwrap();
            let symlink_err = session_personal_dir(
                ctx,
                SessionPersonalDirParams {
                    agent_uuid: "a2".into(),
                    change: Some("chg-1".into()),
                    path: None,
                    create: true,
                    coordinator_token: Some(token),
                },
            )
            .await
            .unwrap_err();
            assert_eq!(symlink_err.kind, KIND_PERSONAL_DIR_DENIED);
        }

        drop(core);
        std::fs::remove_dir_all(root).unwrap();
    }
}
