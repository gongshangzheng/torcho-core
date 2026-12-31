use crate::orchestration::core_sm::AgentRow;
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::handles::is_canonical_id;
use crate::rpc::RpcError;
use crate::terminals::{CHILD_LABEL_SPACE, Registry, Terminal};
use std::collections::BTreeMap;

pub(in crate::api) fn bound_agent_label(terminals: &BTreeMap<u32, Terminal>, agent: &AgentRow) -> Option<String> {
    let id = agent.terminal_address.as_deref().and_then(crate::terminals::parse_id)?;
    let terminal = terminals.get(&id)?;
    terminal
        .terminal_label
        .as_ref()
        .filter(|label| {
            label.space == CHILD_LABEL_SPACE
                && label.terminal_id == terminal.address
                && label.owner.as_deref() == Some(agent.agent_uuid.as_str())
        })
        .map(|label| label.label.clone())
}

pub(in crate::api) fn resolve_agent(reg: &Registry, store: &CoreStore, raw: &str) -> Result<String, RpcError> {
    if !is_canonical_id(raw) {
        match reg.resolve_by_label(CHILD_LABEL_SPACE, raw) {
            Ok(terminal_id) => {
                let label = reg.resolve_terminal_label(terminal_id)?;
                if let Some(owner) = label.owner.as_deref()
                    && store
                        .state()
                        .agents
                        .get(owner)
                        .is_some_and(|agent| agent.terminal_address.as_deref() == Some(label.terminal_id.as_str()))
                {
                    return Ok(owner.to_string());
                }
                return Err(RpcError::new("not_found", format!("agent {raw} not found"), "check the ID or handle"));
            }
            Err(_) if reg.is_label_retired(CHILD_LABEL_SPACE, raw) => {
                return Err(RpcError::new("not_found", format!("agent {raw} not found"), "check the ID or handle"));
            }
            Err(_) => {}
        }
    }
    if store.state().agents.contains_key(raw) {
        return Ok(raw.to_string());
    }
    Err(RpcError::new("not_found", format!("agent {raw} not found"), "check the ID or handle"))
}

pub(in crate::api) fn resolve_node(store: &CoreStore, raw: &str) -> Result<String, RpcError> {
    resolve(raw, "node", store.state().nodes.contains_key(raw), || store.node_uuid_by_handle(raw))
}

fn resolve(
    raw: &str,
    entity: &str,
    key_exists: bool,
    by_handle: impl FnOnce() -> Vec<String>,
) -> Result<String, RpcError> {
    if !is_canonical_id(raw) {
        let candidates = by_handle();
        match candidates.as_slice() {
            [id] => return Ok(id.clone()),
            [] => {}
            _ => {
                let candidates = candidates.iter().map(|id| format!("{raw} ({id})")).collect::<Vec<_>>().join(", ");
                return Err(RpcError::invalid_params(format!("ambiguous {entity} handle: {candidates}")));
            }
        }
    }
    if key_exists {
        return Ok(raw.to_string());
    }
    Err(RpcError::new("not_found", format!("{entity} {raw} not found"), "check the ID or handle"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::sandbox::EnforcementState;

    #[test]
    fn resolves_ids_handles_and_ambiguous_imports() {
        let mut store = CoreStore::empty();
        for id in ["first", "second"] {
            store.state_mut().agents.insert(
                id.into(),
                AgentRow {
                    agent_uuid: id.into(),
                    handle: "worker-1".into(),
                    display_name: id.into(),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: None,
                    worktree_uuid: None,
                    node_queue: vec![],
                    inbox: vec![],
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Headless,
                    terminal_address: None,
                    session: None,
                },
            );
            store.state_mut().nodes.insert(
                id.into(),
                NodeRow {
                    node_uuid: id.into(),
                    handle: "node-1".into(),
                    node_kind: crate::orchestration::core_sm::NodeKind::Task,
                    title: "test node".into(),
                    summary: "test node summary".into(),
                    revision: 0,
                    state: NodeState::Pending,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: Default::default(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                },
            );
        }
        let reg = Registry::default();
        assert_eq!(resolve_agent(&reg, &store, "worker-1").unwrap_err().kind, "not_found");
        let node_err = resolve_node(&store, "node-1").unwrap_err();
        assert_eq!(node_err.kind, "invalid_params");
        assert!(node_err.message.contains("node-1 (first)"));
        assert!(node_err.message.contains("node-1 (second)"));
        assert_eq!(resolve_agent(&reg, &store, "first").unwrap(), "first");
        assert_eq!(resolve_node(&store, "first").unwrap(), "first");
        assert_eq!(resolve_agent(&reg, &store, "missing").unwrap_err().kind, "not_found");
        assert_eq!(resolve_node(&store, "missing").unwrap_err().kind, "not_found");
        for id in ["0123456789abcdef0123456789abcdef", "01234567-89ab-cdef-0123-456789abcdef"] {
            assert_eq!(resolve_agent(&reg, &store, id).unwrap_err().kind, "not_found");
            assert_eq!(resolve_node(&store, id).unwrap_err().kind, "not_found");
        }
        store.state_mut().agents.remove("second");
        store.state_mut().nodes.remove("second");
        assert_eq!(resolve_agent(&reg, &store, "worker-1").unwrap_err().kind, "not_found");
        assert_eq!(resolve_node(&store, "node-1").unwrap(), "first");
        for canonical in ["0123456789abcdef0123456789abcdef", "01234567-89ab-cdef-0123-456789abcdef"] {
            store.state_mut().agents.get_mut("first").unwrap().handle = canonical.into();
            store.state_mut().nodes.get_mut("first").unwrap().handle = canonical.into();
            assert_eq!(resolve_agent(&reg, &store, canonical).unwrap_err().kind, "not_found");
            assert_eq!(resolve_node(&store, canonical).unwrap_err().kind, "not_found");
        }
    }

    #[test]
    fn resolves_live_child_terminal_labels_and_rejects_cmd_stale_and_retired() {
        use crate::terminals::{KIND_LABEL_TAKEN, LabelSource, NewTerminal};

        let mut reg = Registry::default();
        let mut store = CoreStore::empty();
        let mk_terminal = |reg: &mut Registry| {
            let id = reg
                .create(NewTerminal { argv: vec!["sh".into()], cwd: "/tmp".into(), ..Default::default() }, 10)
                .unwrap();
            let addr = reg.terminals.get(&id).unwrap().address.clone();
            (id, addr)
        };
        let mk_agent = |id: &str, handle: &str, addr: &str| AgentRow {
            agent_uuid: id.into(),
            handle: handle.into(),
            display_name: id.into(),
            revision: 0,
            state: AgentState::Ready,
            parent_agent_uuid: None,
            worktree_uuid: None,
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Headless,
            terminal_address: Some(addr.into()),
            session: None,
        };

        let (t1, addr1) = mk_terminal(&mut reg);
        let (_t2, addr2) = mk_terminal(&mut reg);
        let (t_cmd, _) = mk_terminal(&mut reg);
        let (t_stale, _) = mk_terminal(&mut reg);

        store.state_mut().agents.insert("agent-1".into(), mk_agent("agent-1", "executor-1", &addr1));
        store.state_mut().agents.insert("agent-2".into(), mk_agent("agent-2", "executor-2", &addr2));
        store.state_mut().agents.insert("decoy-cmd".into(), mk_agent("decoy-cmd", "amber-fox", "t999"));
        store.state_mut().agents.insert("decoy-stale".into(), mk_agent("decoy-stale", "bright-heron", "t998"));

        let label = reg
            .assign_semantic_terminal_label(t1, CHILD_LABEL_SPACE, "agent-1", LabelSource::Dispatch, Some("agent-1"))
            .unwrap();
        assert_eq!(resolve_agent(&reg, &store, &label.label).unwrap(), "agent-1");
        assert_eq!(
            bound_agent_label(&reg.terminals, &store.state().agents["agent-1"]).as_deref(),
            Some(label.label.as_str())
        );
        assert_eq!(bound_agent_label(&reg.terminals, &store.state().agents["decoy-cmd"]), None);
        assert_eq!(bound_agent_label(&reg.terminals, &store.state().agents["decoy-stale"]), None);

        let dup = reg
            .assign_terminal_label(t_cmd, CHILD_LABEL_SPACE, Some(&label.label), LabelSource::Dispatch, None)
            .unwrap_err();
        assert_eq!(dup.kind, KIND_LABEL_TAKEN);
        assert_eq!(resolve_agent(&reg, &store, &label.label).unwrap(), "agent-1");

        store.state_mut().agents.get_mut("agent-1").unwrap().display_name = "renamed-role-switched".into();
        reg.label(
            t1,
            &std::collections::BTreeMap::from([("role".into(), "reviewer".into()), ("name".into(), "renamed".into())]),
        )
        .unwrap();
        assert_eq!(resolve_agent(&reg, &store, &label.label).unwrap(), "agent-1");

        let t_other_space = mk_terminal(&mut reg).0;
        reg.assign_terminal_label(
            t_other_space,
            "ws-1",
            Some("other-space-fox"),
            LabelSource::Dispatch,
            Some("agent-1"),
        )
        .unwrap();
        assert_eq!(resolve_agent(&reg, &store, "other-space-fox").unwrap_err().kind, "not_found");

        let t_keep = reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/tmp".into(), keep: true, ..Default::default() }, 12)
            .unwrap();
        let addr_keep = reg.terminals.get(&t_keep).unwrap().address.clone();
        store.state_mut().agents.insert("agent-keep".into(), mk_agent("agent-keep", "executor-keep", &addr_keep));
        let keep_label = reg
            .assign_semantic_terminal_label(
                t_keep,
                CHILD_LABEL_SPACE,
                "agent-keep",
                LabelSource::Dispatch,
                Some("agent-keep"),
            )
            .unwrap();
        reg.finish(t_keep, None, None, "stopped_by_restart", 15);
        assert_eq!(resolve_agent(&reg, &store, &keep_label.label).unwrap(), "agent-keep");

        for canonical in ["0123456789abcdef0123456789abcdef", "01234567-89ab-cdef-0123-456789abcdef"] {
            let t_canonical = mk_terminal(&mut reg).0;
            reg.assign_terminal_label(
                t_canonical,
                CHILD_LABEL_SPACE,
                Some(canonical),
                LabelSource::Dispatch,
                Some("agent-1"),
            )
            .unwrap();
            assert_eq!(resolve_agent(&reg, &store, canonical).unwrap_err().kind, "not_found");
        }

        reg.assign_terminal_label(t_cmd, CHILD_LABEL_SPACE, Some("amber-fox"), LabelSource::Dispatch, None).unwrap();
        assert_eq!(resolve_agent(&reg, &store, "amber-fox").unwrap_err().kind, "not_found");

        reg.assign_terminal_label(
            t_stale,
            CHILD_LABEL_SPACE,
            Some("bright-heron"),
            LabelSource::Dispatch,
            Some("agent-2"),
        )
        .unwrap();
        assert_eq!(resolve_agent(&reg, &store, "bright-heron").unwrap_err().kind, "not_found");

        store.state_mut().agents.insert("decoy-retired".into(), mk_agent("decoy-retired", &label.label, "t997"));
        reg.finish(t1, Some(0), None, "exited", 20);
        assert!(reg.is_label_retired(CHILD_LABEL_SPACE, &label.label));
        assert_eq!(resolve_agent(&reg, &store, &label.label).unwrap_err().kind, "not_found");

        let (t_next, _) = mk_terminal(&mut reg);
        let next_label = reg
            .assign_semantic_terminal_label(
                t_next,
                CHILD_LABEL_SPACE,
                "agent-1",
                LabelSource::Dispatch,
                Some("agent-1"),
            )
            .unwrap();
        assert_ne!(next_label.label, label.label);
    }
}
