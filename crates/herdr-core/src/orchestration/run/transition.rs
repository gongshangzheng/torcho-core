//! Transition adapter delegating exclusively to `core_sm::transition_node`
//! (8 `NodeState` values, 11 `NodeEvent` values). Zero legacy 9-state logic.

use crate::orchestration::core_sm::{
    NodeEvent, NodeRow, NodeState, NodeTransitionContext, NodeWaitInfo, transition_node,
};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::{Edge, Outcome, ParkCause, Run, trim_history};
use crate::rpc::RpcError;
use std::collections::BTreeSet;

pub const KIND_ILLEGAL: &str = crate::orchestration::core_sm::KIND_INVALID_TRANSITION;
pub const KIND_PRECONDITION: &str = "precondition_unmet";

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Observed {
    pub now_ms: u64,
    pub ctx: NodeTransitionContext,
    pub park_cause: Option<ParkCause>,
    pub skip: bool,
    pub note: String,
    pub basis: String,
    pub outcome: Option<Outcome>,
    pub dirty_paths: Vec<String>,
    pub code_writers: BTreeSet<String>,
}

impl Observed {
    pub fn with_wait(now_ms: u64, wait_info: NodeWaitInfo, cause: ParkCause) -> Self {
        Self {
            now_ms,
            ctx: NodeTransitionContext { wait_info: Some(wait_info), ..Default::default() },
            park_cause: Some(cause),
            ..Default::default()
        }
    }

    pub fn cancel(now_ms: u64, outcome: Outcome, note: impl Into<String>) -> Self {
        Self { now_ms, skip: true, note: note.into(), outcome: Some(outcome), ..Default::default() }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdgeDraft {
    pub to: NodeState,
    pub skip: bool,
    pub clear_wait: bool,
    pub increment_attempt: bool,
}

pub fn not_found(run_id: &str, attempt: u32) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no execution {run_id} attempt {attempt}"),
        "run `torcho ls` to see the recorded executions",
    )
}

/// Evaluate one `NodeEvent` against the Node state using the canonical
/// `core_sm::transition_node` matrix.
pub fn step(record: &Run, node: &NodeRow, event: NodeEvent, observed: &Observed) -> Result<EdgeDraft, RpcError> {
    if node.state == NodeState::Verifying && event == NodeEvent::VerificationPassed {
        let actor = observed.ctx.actor_agent_uuid.as_deref().unwrap_or_default();
        crate::orchestration::verify_state::guard_signoff(&record.agent_uuid, actor, &observed.dirty_paths)?;
        crate::orchestration::verify_state::check_not_code_writer(actor, &observed.code_writers)?;
    }
    let tr = transition_node(node.state, event, &observed.ctx)?;
    Ok(EdgeDraft {
        to: tr.next_state,
        skip: observed.skip,
        clear_wait: tr.clear_wait,
        increment_attempt: tr.increment_attempt,
    })
}

pub fn apply(
    store: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    event: NodeEvent,
    observed: &Observed,
) -> Result<Run, RpcError> {
    let current = store.run_record(run_id, attempt).cloned().ok_or_else(|| not_found(run_id, attempt))?;
    let node = store.run_node(&current).cloned().ok_or_else(|| not_found(run_id, attempt))?;
    if node.attempt != current.attempt {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!("run {run_id} attempt {attempt} is not the Node current attempt {}", node.attempt),
            "inspect the current execution rather than mutating an old attempt",
        ));
    }
    let draft = step(&current, &node, event, observed)?;
    let from = node.state;
    let mut next = current.clone();
    apply_edge_to(&mut next, from, event, &draft, observed);
    store.put_run(next.clone())?;
    let mut next_node = node;
    next_node.state = draft.to;
    if event == NodeEvent::Block {
        next_node.wait = observed.ctx.wait_info.clone();
        next_node.park_cause = observed.park_cause;
    } else if draft.clear_wait || draft.to != NodeState::Waiting {
        next_node.wait = None;
        next_node.park_cause = None;
    }
    if next_node.state.is_terminal() {
        next_node.decision_cursor = None;
    }
    next_node.revision = next_node.revision.saturating_add(1);
    store.state_mut().nodes.insert(next_node.node_uuid.clone(), next_node);
    Ok(next)
}

pub fn apply_edge_to(record: &mut Run, from: NodeState, event: NodeEvent, draft: &EdgeDraft, observed: &Observed) {
    record.history.push(Edge {
        event,
        from: Some(from),
        to: draft.to,
        skip: draft.skip,
        ms: observed.now_ms,
        note: observed.note.clone(),
        basis: observed.basis.clone(),
    });
    trim_history(&mut record.history);
    record.updated_ms = observed.now_ms;
    if let Some(outcome) = observed.outcome {
        record.outcome = Some(outcome);
    } else if draft.to == NodeState::Completed {
        record.outcome = Some(Outcome::Completed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::sample_record;

    fn store_with(record: Run, state: NodeState) -> CoreStore {
        let mut store = CoreStore::empty();
        store
            .insert_agent(crate::orchestration::core_sm::AgentRow {
                agent_uuid: record.agent_uuid.clone(),
                handle: "agent-1".into(),
                display_name: "agent".into(),
                revision: 0,
                state: crate::orchestration::core_sm::AgentState::Ready,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
                window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
        store
            .insert_node(NodeRow {
                node_uuid: record.node_uuid.clone(),
                handle: "node-1".into(),
                revision: 0,
                state,
                attempt: record.attempt,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        store.put_run(record).unwrap();
        store
    }

    #[test]
    fn transitions_delegate_to_core_sm_and_reject_illegal_edges() {
        let rec = sample_record(NodeState::Active);
        let id = rec.run_id.clone();
        let driver = rec.agent_uuid.clone();
        let mut table = store_with(rec, NodeState::Active);

        let verifying =
            apply(&mut table, &id, 1, NodeEvent::NormalTurnEnd, &Observed { now_ms: 2000, ..Default::default() })
                .expect("Active -> Verifying");
        assert_eq!(table.run_state(&verifying), NodeState::Verifying);

        let err = apply(&mut table, &id, 1, NodeEvent::NormalTurnEnd, &Observed { now_ms: 2100, ..Default::default() })
            .expect_err("Verifying cannot NormalTurnEnd");
        assert_eq!(err.kind, KIND_ILLEGAL);

        let denied = apply(
            &mut table,
            &id,
            1,
            NodeEvent::VerificationPassed,
            &Observed {
                now_ms: 2150,
                ctx: NodeTransitionContext { actor_agent_uuid: Some(driver), ..Default::default() },
                ..Default::default()
            },
        )
        .expect_err("the driver cannot sign its own verification");
        assert_eq!(denied.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);

        for actor in [None, Some("   ".to_string())] {
            let missing = apply(
                &mut table,
                &id,
                1,
                NodeEvent::VerificationPassed,
                &Observed {
                    now_ms: 2152,
                    ctx: NodeTransitionContext { actor_agent_uuid: actor, ..Default::default() },
                    ..Default::default()
                },
            )
            .expect_err("a missing or blank verifier principal cannot sign");
            assert_eq!(missing.kind, "invalid_params");
        }

        let writer = apply(
            &mut table,
            &id,
            1,
            NodeEvent::VerificationPassed,
            &Observed {
                now_ms: 2155,
                ctx: NodeTransitionContext { actor_agent_uuid: Some("writer-1".into()), ..Default::default() },
                code_writers: BTreeSet::from(["writer-1".to_string()]),
                ..Default::default()
            },
        )
        .expect_err("a recorded code writer cannot sign even under another principal name");
        assert_eq!(writer.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);

        let dirty = apply(
            &mut table,
            &id,
            1,
            NodeEvent::VerificationPassed,
            &Observed {
                now_ms: 2160,
                ctx: NodeTransitionContext { actor_agent_uuid: Some("system:verifier".into()), ..Default::default() },
                dirty_paths: vec!["M src/lib.rs".into()],
                ..Default::default()
            },
        )
        .expect_err("a dirty worktree blocks signoff even for an independent verifier");
        assert_eq!(dirty.kind, crate::orchestration::verify_state::KIND_DIRTY_WORKTREE);

        let completed = apply(
            &mut table,
            &id,
            1,
            NodeEvent::VerificationPassed,
            &Observed {
                now_ms: 2200,
                ctx: NodeTransitionContext { actor_agent_uuid: Some("system:verifier".into()), ..Default::default() },
                ..Default::default()
            },
        )
        .expect("Verifying -> Completed");
        assert_eq!(table.run_state(&completed), NodeState::Completed);
        assert_eq!(completed.outcome, Some(Outcome::Completed));
    }
}
