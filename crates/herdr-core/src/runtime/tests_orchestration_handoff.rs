use super::super::tests::{remove_root, test_core};
use super::super::*;

#[test]
fn a_finish_releases_a_handoff_source_after_observed_exit() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::core_sm::{
        AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState, QueueEntry, QueueReservation,
    };
    use crate::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
    use crate::orchestration::sandbox::EnforcementState;
    let (core, root) = test_core();
    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 250 } else { 500 }),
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
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
    let id = {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&id).unwrap().pid = Some(41);
        let address = st.reg.terminals[&id].address.clone();
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: "n".into(),
                handle: "node-1".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 3,
                queue_reservation: Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() }),
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration
            .core
            .insert_agent(AgentRow {
                agent_uuid: "source".into(),
                handle: "source-1".into(),
                display_name: "source".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: Some("wt".into()),
                node_queue: vec![QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 3 }],
                inbox: vec![],
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: Some(address),
                session: None,
            })
            .unwrap();
        st.orchestration.core.state_mut().worktree_bindings.insert("wt".into(), "source".into());
        st.orchestration
            .core
            .tx_handoff_request_with_target(
                HandoffAuditRecord {
                    request: HandoffRequest {
                        handoff_id: "h".into(),
                        source_agent_uuid: Some("source".into()),
                        target_agent_uuid: "target".into(),
                        node_uuid: Some("n".into()),
                        worktree_uuid: Some("wt".into()),
                        expected_revision: Some(0),
                        summary: "summary".into(),
                        next_steps: "next".into(),
                        reason: "429".into(),
                        mode: crate::orchestration::handoff::HandoffMode::FullSession,
                        source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
                        target_cwd: None,
                        source_session: crate::orchestration::role_adapters::SessionRef {
                            agent: "codex".into(),
                            native_session_id: "0199b3c0-0000-7000-8000-000000000001".into(),
                            provider: "openai".into(),
                            model: "gpt-5".into(),
                            account_home: "/home/pi".into(),
                        },
                    },
                    mode: crate::orchestration::handoff::HandoffMode::FullSession,
                    source_session: crate::orchestration::role_adapters::SessionRef {
                        agent: "codex".into(),
                        native_session_id: "0199b3c0-0000-7000-8000-000000000001".into(),
                        provider: "openai".into(),
                        model: "gpt-5".into(),
                        account_home: "/home/pi".into(),
                    },
                    group_uuid: None,
                    references: vec![],
                    source_grant_id: Some("source-grant".into()),
                    target_grant_id: Some("target-grant".into()),
                    phase: HandoffPhase::Requested,
                    actual_revision: None,
                    result: None,
                },
                Some(HandoffTargetSpec {
                    agent: "codex".into(),
                    model: Some("gpt-5".into()),
                    provider: Some("openai".into()),
                    account_home: Some("/home/pi".into()),
                    args: vec![],
                }),
                Some(HandoffTargetInit {
                    role_token: "worker".into(),
                    display_name: None,
                    parent_agent_uuid: None,
                    state: AgentState::Ready,
                    window_mode: AgentWindowMode::Visible,
                }),
                &authority,
                1,
            )
            .unwrap();
        st.orchestration.save_core_state().unwrap();
        id
    };
    {
        let mut st = core.lock();
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        let transaction = &st.orchestration.core.state().handoffs["h"];
        assert_eq!(transaction.record.phase, HandoffPhase::Released);
        assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Retired);
        assert_eq!(st.orchestration.core.state().nodes["n"].state, NodeState::Ready);
        assert!(!st.orchestration.core.state().worktree_bindings.contains_key("wt"));
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let reloaded = crate::orchestration::core_store::CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.state().handoffs["h"].record.phase, HandoffPhase::Released);
    assert_eq!(reloaded.state().handoff_audit.len(), 3);
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_reconciles_unknown_batch_launches_from_reserved_terminals() {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchItemState, BatchScopeKey,
        BatchStatus, BatchTaskIdentity,
    };
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::{AdmissionTx, DispatchStartTx};
    use crate::orchestration::run::sample_record;
    use crate::orchestration::sandbox::EnforcementState;
    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-recover");
    let live_id;
    let live_unbound_id;
    let unknown_id;
    {
        let mut st = core.lock();
        live_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&live_id).unwrap().pid = Some(4242);
        live_unbound_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&live_unbound_id).unwrap().pid = Some(4243);
        unknown_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
    }
    let live_address = crate::terminals::address(live_id);
    let live_unbound_address = crate::terminals::address(live_unbound_id);
    let unknown_address = crate::terminals::address(unknown_id);
    let absent_address = crate::terminals::address(900);
    let items = [
        ("task-live", "n-live", "a-live", "wt-live", "adm-live"),
        ("task-live-unbound", "n-live-unbound", "a-live-unbound", "wt-live-unbound", "adm-live-unbound"),
        ("task-absent", "n-absent", "a-absent", "wt-absent", "adm-absent"),
        ("task-unknown", "n-unknown", "a-unknown", "wt-unknown", "adm-unknown"),
    ];
    {
        let mut st = core.lock();
        for (_, node_uuid, agent_uuid, worktree_uuid, _) in items {
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: node_uuid.into(),
                    handle: format!("node-{node_uuid}"),
                    node_kind: crate::orchestration::core_sm::NodeKind::Task,
                    title: "test node".into(),
                    summary: "test node summary".into(),
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: Default::default(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .unwrap();
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: agent_uuid.into(),
                    handle: format!("worker-{agent_uuid}"),
                    display_name: agent_uuid.into(),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: None,
                    worktree_uuid: Some(worktree_uuid.into()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: None,
                })
                .unwrap();
        }
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-recover".into(),
                scope: scope.clone(),
                repo_id: "repo-1".into(),
                changes: vec![],
                defaults: BatchDefaults::default(),
                items: items
                    .iter()
                    .map(|(task, node_uuid, agent_uuid, worktree_uuid, _)| BatchCommitItem {
                        task: Some(BatchTaskIdentity::Direct { task_key: (*task).into() }),
                        overrides: BatchItemOverride {
                            worktree_uuid: Some((*worktree_uuid).into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: Default::default(),
                        node_uuid: Some((*node_uuid).into()),
                        agent_uuid: Some((*agent_uuid).into()),
                        worktree_uuid: None,
                        attempt: Some(1),
                    })
                    .collect(),
                source_sha256: Default::default(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        for (i, (_task, node_uuid, agent_uuid, worktree_uuid, admission_id)) in items.iter().enumerate() {
            let admission = st
                .orchestration
                .core
                .tx_admission(AdmissionTx {
                    node_uuid: (*node_uuid).into(),
                    expected_node_revision: 0,
                    agent_uuid: (*agent_uuid).into(),
                    expected_agent_revision: 0,
                    admission_id: (*admission_id).into(),
                    worktree_uuid: Some((*worktree_uuid).into()),
                })
                .unwrap();
            let start = st
                .orchestration
                .core
                .tx_dispatch_start(DispatchStartTx {
                    node_uuid: (*node_uuid).into(),
                    expected_node_revision: admission.node_revision,
                    agent_uuid: (*agent_uuid).into(),
                    expected_agent_revision: admission.agent_revision,
                    admission_id: (*admission_id).into(),
                })
                .unwrap();
            let address = match i {
                0 => live_address.as_str(),
                1 => live_unbound_address.as_str(),
                2 => absent_address.as_str(),
                _ => unknown_address.as_str(),
            };
            st.orchestration
                .core
                .tx_batch_launch_intent(&scope, node_uuid, Some(agent_uuid), start.attempt, address, 1001)
                .unwrap();
            if *node_uuid == "n-live" {
                let mut run = sample_record(NodeState::Active);
                run.node_uuid = (*node_uuid).into();
                run.agent_uuid = (*agent_uuid).into();
                run.workspace_id = None;
                run.terminal = None;
                crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
            }
        }
    }
    core.reconcile_batch_launches_at_startup();
    {
        let st = core.lock();
        let record = st.orchestration.core.state().batches.get(&scope).unwrap();
        let item = |task: &str| {
            record
                .items
                .iter()
                .find(|item| item.task == Some(BatchTaskIdentity::Direct { task_key: task.into() }))
                .unwrap()
        };
        assert_eq!(item("task-live").state, BatchItemState::Started);
        assert_eq!(item("task-live").reserved_terminal_id.as_deref(), Some(live_address.as_str()));
        assert_eq!(item("task-live-unbound").state, BatchItemState::Unknown);
        assert_eq!(item("task-live-unbound").reserved_terminal_id.as_deref(), Some(live_unbound_address.as_str()));
        assert!(
            item("task-live-unbound")
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("terminal launch binding failed")),
            "{:?}",
            item("task-live-unbound").reason
        );
        assert_eq!(item("task-absent").state, BatchItemState::Failed);
        assert_eq!(item("task-absent").reserved_terminal_id.as_deref(), Some(absent_address.as_str()));
        assert_eq!(item("task-unknown").state, BatchItemState::Unknown);
        assert_eq!(item("task-unknown").reserved_terminal_id.as_deref(), Some(unknown_address.as_str()));
        assert_eq!(record.status, BatchStatus::Partial);

        let state = st.orchestration.core.state();
        assert_eq!(state.agents["a-live"].terminal_address.as_deref(), Some(live_address.as_str()));
        assert_eq!(state.nodes["n-live"].state, NodeState::Active);
        assert_eq!(state.worktree_bindings.get("wt-live").map(String::as_str), Some("a-live"));
        assert!(state.agents["a-live-unbound"].terminal_address.is_none());
        assert_eq!(state.nodes["n-live-unbound"].state, NodeState::Active);
        assert!(state.nodes["n-live-unbound"].queue_reservation.is_some());

        assert_eq!(state.nodes["n-absent"].state, NodeState::Ready);
        assert!(state.nodes["n-absent"].queue_reservation.is_none());
        assert_eq!(state.agents["a-absent"].state, AgentState::Idle);
        assert!(state.agents["a-absent"].node_queue.is_empty());
        assert!(state.agents["a-absent"].worktree_uuid.is_none());
        assert!(!state.worktree_bindings.contains_key("wt-absent"));

        assert_eq!(state.nodes["n-unknown"].state, NodeState::Active);
        assert!(state.nodes["n-unknown"].queue_reservation.is_some());
        assert_eq!(state.agents["a-unknown"].state, AgentState::Active);
        assert_eq!(state.worktree_bindings.get("wt-unknown").map(String::as_str), Some("a-unknown"));
        assert!(state.agents["a-unknown"].terminal_address.is_none());
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let reloaded = crate::orchestration::core_store::CoreStore::load(&dir).unwrap();
    let persisted = reloaded.state().batches.get(&scope).unwrap();
    let persisted_state = |task: &str| {
        persisted
            .items
            .iter()
            .find(|item| item.task == Some(BatchTaskIdentity::Direct { task_key: task.into() }))
            .unwrap()
            .state
    };
    assert_eq!(persisted_state("task-live"), BatchItemState::Started);
    assert_eq!(persisted_state("task-live-unbound"), BatchItemState::Unknown);
    assert_eq!(persisted_state("task-absent"), BatchItemState::Failed);
    assert_eq!(persisted_state("task-unknown"), BatchItemState::Unknown);
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn run_kill_cancels_the_node_through_core_sm_and_reloads_cleanly() {
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::CoreStore;
    use crate::orchestration::run::sample_record;
    use crate::orchestration::sandbox::EnforcementState;
    use serde_json::json;

    let (mut core, root) = test_core();
    let token = "11".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let run_id = "0123456789abcdef01234567".to_string();
    let node_uuid = "node-0123456789abcdef01234567".to_string();
    let agent_uuid = "agent-0123456789abcdef01234567".to_string();
    {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        st.reg.finish(id, Some(0), None, "exited", now_ms());
        let address = st.reg.terminals[&id].address.clone();
        let mut run = sample_record(NodeState::Active);
        run.run_id = run_id.clone();
        run.node_uuid = node_uuid.clone();
        run.agent_uuid = agent_uuid.clone();
        run.terminal = Some(address);
        run.workspace_id = None;
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        st.orchestration.core.state_mut().agents.insert(
            agent_uuid.clone(),
            AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle: "worker".into(),
                display_name: "worker".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            },
        );
        st.orchestration.core.state_mut().nodes.insert(
            node_uuid.clone(),
            NodeRow {
                node_uuid: node_uuid.clone(),
                handle: "worker".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            },
        );
    }
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let tree = json!({
        "tree_id": "triage",
        "root_id": "q1",
        "max_depth": 2,
        "timeout_action": "escalate",
        "questions": {
            "q1": {
                "id": "q1",
                "prompt": "Proceed?",
                "options": {
                    "go-on": {"kind": "leaf", "action": "continue"},
                    "stop-now": {"kind": "leaf", "action": "escalate"}
                }
            }
        }
    });
    crate::api::dispatch(&call, "decision.tree_put", json!({"tree": tree, "coordinator_token": token}))
        .await
        .expect("decision.tree_put");
    crate::api::dispatch(
        &call,
        "decision.start",
        json!({
            "node_uuid": node_uuid.clone(),
            "tree_id": "triage",
            "wait_owner": "human:owner",
            "coordinator_token": token
        }),
    )
    .await
    .expect("decision.start");
    {
        let st = core.lock();
        let node = &st.orchestration.core.state().nodes[&node_uuid];
        assert_eq!(node.state, NodeState::Waiting);
        assert!(node.wait.is_some());
        assert!(node.decision_cursor.is_some());
    }
    let killed = crate::api::dispatch(
        &call,
        "run.kill",
        json!({"run_id": run_id.clone(), "attempt": 1, "coordinator_token": token}),
    )
    .await
    .expect("run.kill");
    assert_eq!(killed["state"], "cancelled", "{killed}");
    {
        let st = core.lock();
        let node = &st.orchestration.core.state().nodes[&node_uuid];
        assert_eq!(node.state, NodeState::Cancelled);
        assert!(node.wait.is_none(), "Cancel clears wait");
        assert!(node.decision_cursor.is_none(), "Cancel clears the decision cursor");
    }
    drop(core);
    let dir = root.join("state").join(crate::orchestration::DIR);
    let reloaded = CoreStore::load(&dir).expect("reload must not report recovery_required");
    let persisted = &reloaded.state().nodes[&node_uuid];
    assert_eq!(persisted.state, NodeState::Cancelled);
    assert!(persisted.wait.is_none());
    assert!(persisted.decision_cursor.is_none());
    remove_root(&root);
}

#[tokio::test]
async fn workspace_preflight_reads_authoritative_agents_leases_and_retention_intents_from_core() {
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::types::WorkspaceRecord;
    use serde_json::json;

    let (mut core, root) = test_core();
    let token = "44".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let workspace_id = "0123456789abcdef01234567";
    {
        let mut st = core.lock();
        let path = root.join("missing-worktree");
        st.orchestration
            .insert_workspace(WorkspaceRecord {
                workspace_id: workspace_id.into(),
                generation: 7,
                repo_id: "repo-1".into(),
                path: path.to_string_lossy().into_owned(),
                branch: "feat/x".into(),
                created_ms: 1,
                common_dir: path.join(".git").to_string_lossy().into_owned(),
                name: "ws".into(),
            })
            .unwrap();
        let agent = |uuid: &str, state: AgentState, worktree: Option<&str>, retention: Option<(&str, &str)>| AgentRow {
            agent_uuid: uuid.into(),
            handle: uuid.into(),
            display_name: uuid.into(),
            revision: 0,
            state,
            parent_agent_uuid: None,
            worktree_uuid: worktree.map(str::to_string),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: retention.map(|(agent, wt)| (agent.to_string(), wt.to_string())),
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        };
        {
            let state = st.orchestration.core.state_mut();
            state
                .agents
                .insert("agent-active".into(), agent("agent-active", AgentState::Active, Some(workspace_id), None));
            state.agents.insert("agent-lease".into(), agent("agent-lease", AgentState::Active, None, None));
            state.agents.insert(
                "agent-retain".into(),
                agent("agent-retain", AgentState::Retired, None, Some(("agent-retain", workspace_id))),
            );
            state.worktree_bindings.insert(workspace_id.into(), "agent-lease".into());
        }
    }
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let report = crate::api::dispatch(
        &call,
        "workspace.preflight",
        json!({"workspace_id": workspace_id, "target": "main", "coordinator_token": token}),
    )
    .await
    .expect("workspace.preflight");
    let occupancy = report["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| item["name"] == "occupancy")
        .expect("occupancy item");
    assert_eq!(occupancy["blocked"], true, "{report}");
    let fact = occupancy["fact"].as_str().expect("fact");
    for holder in ["agent-active", "agent-lease", "agent-retain"] {
        assert!(fact.contains(holder), "occupancy fact names {holder}: {fact}");
    }
    drop(core);
    remove_root(&root);
}

fn seed_compacting_handoff(
    core: &Arc<Core>,
    agent_kind: &str,
    source_pid: Option<u32>,
    source_exited: bool,
    run_text: Option<&str>,
) -> u32 {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::core_sm::{
        AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState, QueueEntry, QueueReservation,
    };
    use crate::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffMode, HandoffPhase, HandoffRequest};
    use crate::orchestration::role_adapters::SessionRef;
    use crate::orchestration::sandbox::EnforcementState;

    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 250 } else { 500 }),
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
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
    let session = SessionRef {
        agent: agent_kind.into(),
        native_session_id: "sess-compact".into(),
        provider: "anthropic".into(),
        model: "claude-opus-4-1".into(),
        account_home: "/home/pi".into(),
    };
    let mut st = core.lock();
    let term_id = st
        .reg
        .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
        .unwrap();
    st.reg.terminals.get_mut(&term_id).unwrap().pid = source_pid;
    let address = st.reg.terminals[&term_id].address.clone();
    if source_exited {
        st.reg.finish(term_id, Some(0), None, "exited", now_ms());
    }
    st.orchestration
        .core
        .insert_node(NodeRow {
            node_uuid: "n".into(),
            handle: "node-1".into(),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "compact node".into(),
            summary: "compact node summary".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 3,
            queue_reservation: Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() }),
            wait: None,
            park_cause: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    st.orchestration
        .core
        .insert_agent(AgentRow {
            agent_uuid: "source".into(),
            handle: "source-1".into(),
            display_name: "source".into(),
            revision: 0,
            state: AgentState::Active,
            parent_agent_uuid: None,
            worktree_uuid: Some("wt".into()),
            node_queue: vec![QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 3 }],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: Some(address.clone()),
            session: Some(session.clone()),
        })
        .unwrap();
    st.orchestration.core.state_mut().worktree_bindings.insert("wt".into(), "source".into());
    if let Some(text) = run_text {
        let mut run = crate::orchestration::run::sample_record(NodeState::Active);
        run.run_id = "run-source".into();
        run.node_uuid = "n".into();
        run.agent_uuid = "source".into();
        run.attempt = 3;
        run.terminal = Some(address);
        run.rounds = vec![crate::orchestration::run::Round {
            round: 1,
            state: "done".into(),
            ended_ms: 1000,
            final_text: text.into(),
            delivered_ms: None,
        }];
        st.orchestration.core.state_mut().runs.insert(run.run_id.clone(), run);
    }
    st.orchestration
        .core
        .tx_handoff_request_with_target(
            HandoffAuditRecord {
                request: HandoffRequest {
                    handoff_id: "h".into(),
                    source_agent_uuid: Some("source".into()),
                    target_agent_uuid: "target".into(),
                    node_uuid: Some("n".into()),
                    worktree_uuid: Some("wt".into()),
                    expected_revision: Some(0),
                    summary: String::new(),
                    next_steps: "continue".into(),
                    reason: "compact".into(),
                    mode: HandoffMode::Compact,
                    source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
                    target_cwd: None,
                    source_session: session.clone(),
                },
                mode: HandoffMode::Compact,
                source_session: session,
                group_uuid: None,
                references: vec![],
                source_grant_id: Some("source-grant".into()),
                target_grant_id: Some("target-grant".into()),
                phase: HandoffPhase::Requested,
                actual_revision: None,
                result: None,
            },
            Some(HandoffTargetSpec {
                agent: agent_kind.into(),
                model: Some("claude-opus-4-1".into()),
                provider: Some("anthropic".into()),
                account_home: Some("/home/pi".into()),
                args: vec![],
            }),
            Some(HandoffTargetInit {
                role_token: "worker".into(),
                display_name: None,
                parent_agent_uuid: None,
                state: AgentState::Ready,
                window_mode: AgentWindowMode::Visible,
            }),
            &authority,
            1,
        )
        .unwrap();
    st.orchestration.save_core_state().unwrap();
    term_id
}

#[test]
fn startup_recovers_compacting_handoff_with_fallback_when_source_exited() {
    use crate::orchestration::core_sm::{AgentState, NodeState};
    use crate::orchestration::handoff::HandoffPhase;
    use crate::orchestration::session_ops::DECLARATION;
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().unwrap();
    seed_compacting_handoff(
        &core,
        "claude",
        Some(41),
        true,
        Some("<thinking>hidden reasoning</thinking>\nvisible summary"),
    );

    core.reconcile_handoffs_at_startup();

    assert!(jobs_rx.try_recv().is_err(), "exited source needs no async compact job");
    let st = core.lock();
    let tx = &st.orchestration.core.state().handoffs["h"];
    assert_eq!(tx.record.phase, HandoffPhase::Released);
    assert_eq!(tx.compact_outcome.as_deref(), Some("fallback_summary"));
    assert!(tx.record.request.summary.starts_with(DECLARATION));
    assert!(tx.record.request.summary.contains("visible summary"));
    assert!(!tx.record.request.summary.contains("hidden reasoning"));
    assert!(!tx.record.request.summary.contains("<thinking>"));
    assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Retired);
    assert_eq!(st.orchestration.core.state().agents["target"].state, AgentState::Ready);
    assert!(st.orchestration.core.state().agents["target"].terminal_address.is_none());
    assert_eq!(st.orchestration.core.state().nodes["n"].state, NodeState::Ready);
    assert!(!st.orchestration.core.state().worktree_bindings.contains_key("wt"));
    drop(st);
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_fails_compacting_handoff_when_source_exited_without_material() {
    use crate::orchestration::core_sm::AgentState;
    use crate::orchestration::handoff::HandoffPhase;
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().unwrap();
    seed_compacting_handoff(&core, "claude", Some(41), true, None);

    core.reconcile_handoffs_at_startup();

    assert!(jobs_rx.try_recv().is_err());
    let st = core.lock();
    let tx = &st.orchestration.core.state().handoffs["h"];
    assert_eq!(tx.record.phase, HandoffPhase::Failed);
    assert_eq!(tx.compact_outcome.as_deref(), Some("unavailable"));
    assert_eq!(tx.record.result.as_deref(), Some("handoff_compact_unavailable"));
    assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Active);
    assert_eq!(st.orchestration.core.state().worktree_bindings.get("wt").map(String::as_str), Some("source"));
    assert!(st.orchestration.core.state().agents["target"].terminal_address.is_none());
    drop(st);
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_keeps_compacting_handoff_barrier_when_source_unknown() {
    use crate::orchestration::core_sm::AgentState;
    use crate::orchestration::handoff::HandoffPhase;
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().unwrap();
    seed_compacting_handoff(&core, "claude", None, false, Some("kept summary"));

    core.reconcile_handoffs_at_startup();

    assert!(jobs_rx.try_recv().is_err(), "unknown liveness must not queue recovery");
    let st = core.lock();
    let tx = &st.orchestration.core.state().handoffs["h"];
    assert_eq!(tx.record.phase, HandoffPhase::Compacting);
    assert!(tx.compact_outcome.is_none());
    assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Active);
    assert_eq!(st.orchestration.core.state().worktree_bindings.get("wt").map(String::as_str), Some("source"));
    assert!(st.orchestration.core.state().agents["target"].terminal_address.is_none());
    drop(st);
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_queues_compacting_handoff_recovery_when_source_live_without_starting_writer() {
    use crate::orchestration::core_sm::AgentState;
    use crate::orchestration::handoff::HandoffPhase;
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().unwrap();
    seed_compacting_handoff(&core, "claude", Some(41), false, Some("live summary"));

    core.reconcile_handoffs_at_startup();

    assert!(
        matches!(jobs_rx.try_recv(), Ok(crate::notes::Job::RecoverCompactingHandoff { handoff_id }) if handoff_id == "h"),
        "live source queues compact_control recovery"
    );
    let st = core.lock();
    let tx = &st.orchestration.core.state().handoffs["h"];
    assert_eq!(tx.record.phase, HandoffPhase::Compacting);
    assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Active);
    assert_eq!(st.orchestration.core.state().agents["target"].state, AgentState::Ready);
    assert!(st.orchestration.core.state().agents["target"].terminal_address.is_none());
    assert_eq!(st.orchestration.core.state().worktree_bindings.get("wt").map(String::as_str), Some("source"));
    drop(st);
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn recover_compacting_handoff_runs_fallback_and_advances_without_second_writer() {
    use crate::orchestration::core_sm::AgentState;
    use crate::orchestration::handoff::HandoffPhase;
    use crate::orchestration::session_ops::DECLARATION;
    let (core, root) = test_core();
    seed_compacting_handoff(&core, "agy", Some(41), false, Some("```thinking\nsecret\n```\nrecovered fallback"));

    crate::api::recover_compacting_handoff(core.clone(), "h".into()).await;

    let st = core.lock();
    let tx = &st.orchestration.core.state().handoffs["h"];
    assert_eq!(tx.record.phase, HandoffPhase::Released);
    assert_eq!(tx.compact_outcome.as_deref(), Some("fallback_summary"));
    assert!(tx.record.request.summary.starts_with(DECLARATION));
    assert!(tx.record.request.summary.contains("recovered fallback"));
    assert!(!tx.record.request.summary.contains("secret"));
    assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Retired);
    assert_eq!(st.orchestration.core.state().agents["target"].state, AgentState::Ready);
    assert!(st.orchestration.core.state().agents["target"].terminal_address.is_none());
    assert!(!st.orchestration.core.state().worktree_bindings.contains_key("wt"));
    drop(st);
    drop(core);
    remove_root(&root);
}
