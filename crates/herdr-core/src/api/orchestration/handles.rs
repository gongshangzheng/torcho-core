use crate::orchestration::core_store::CoreStore;
use crate::orchestration::handles::is_canonical_id;
use crate::rpc::RpcError;

pub(in crate::api) fn resolve_agent(store: &CoreStore, raw: &str) -> Result<String, RpcError> {
    resolve(raw, "agent", store.state().agents.contains_key(raw), || store.agent_uuid_by_handle(raw))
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
        for (resolve, handle) in
            [(resolve_agent as fn(&CoreStore, &str) -> Result<String, RpcError>, "worker-1"), (resolve_node, "node-1")]
        {
            let error = resolve(&store, handle).unwrap_err();
            assert_eq!(error.kind, "invalid_params");
            assert!(error.message.contains(&format!("{handle} (first)")));
            assert!(error.message.contains(&format!("{handle} (second)")));
            assert_eq!(resolve(&store, "first").unwrap(), "first");
            assert_eq!(resolve(&store, "missing").unwrap_err().kind, "not_found");
            for id in ["0123456789abcdef0123456789abcdef", "01234567-89ab-cdef-0123-456789abcdef"] {
                assert_eq!(resolve(&store, id).unwrap_err().kind, "not_found");
            }
        }
        store.state_mut().agents.remove("second");
        store.state_mut().nodes.remove("second");
        assert_eq!(resolve_agent(&store, "worker-1").unwrap(), "first");
        assert_eq!(resolve_node(&store, "node-1").unwrap(), "first");
        for canonical in ["0123456789abcdef0123456789abcdef", "01234567-89ab-cdef-0123-456789abcdef"] {
            store.state_mut().agents.get_mut("first").unwrap().handle = canonical.into();
            store.state_mut().nodes.get_mut("first").unwrap().handle = canonical.into();
            assert_eq!(resolve_agent(&store, canonical).unwrap_err().kind, "not_found");
            assert_eq!(resolve_node(&store, canonical).unwrap_err().kind, "not_found");
        }
    }
}
