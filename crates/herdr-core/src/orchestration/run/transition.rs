//! Transition adapter delegating exclusively to `core_sm::transition_node`
//! (8 `NodeState` values, 11 `NodeEvent` values). Zero legacy 9-state logic.

use crate::orchestration::core_sm::{
    NodeEvent, NodeState, NodeTransitionContext, NodeWaitInfo, transition_node,
};
use crate::orchestration::run::{Edge, Outcome, ParkCause, Run, Table, trim_history};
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
}

pub fn not_found(run_id: &str, attempt: u32) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no execution {run_id} attempt {attempt}"),
        "run `torcho ls` to see the recorded executions",
    )
}

/// Evaluate one `NodeEvent` against the execution's `NodeState` using the
/// canonical `core_sm::transition_node` matrix.
pub fn step(record: &Run, event: NodeEvent, observed: &Observed) -> Result<EdgeDraft, RpcError> {
    if record.state == NodeState::Verifying && event == NodeEvent::VerificationPassed {
        let actor = observed.ctx.actor_agent_uuid.as_deref().unwrap_or_default();
        crate::orchestration::verify_state::guard_signoff(&record.run_id, actor, &observed.dirty_paths)?;
        crate::orchestration::verify_state::check_not_code_writer(actor, &observed.code_writers)?;
    }
    let tr = transition_node(record.state, event, &observed.ctx)?;
    Ok(EdgeDraft { to: tr.next_state, skip: observed.skip, clear_wait: tr.clear_wait })
}

pub fn apply(
    table: &mut Table,
    run_id: &str,
    attempt: u32,
    event: NodeEvent,
    observed: &Observed,
) -> Result<Run, RpcError> {
    let current = table.get(run_id, attempt).cloned().ok_or_else(|| not_found(run_id, attempt))?;
    let draft = step(&current, event, observed)?;
    let mut next = current;
    apply_edge(&mut next, event, &draft, observed);
    table.put(next)
}

pub fn apply_edge(record: &mut Run, event: NodeEvent, draft: &EdgeDraft, observed: &Observed) {
    let from = record.state;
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
    record.state = draft.to;
    record.updated_ms = observed.now_ms;
    if event == NodeEvent::Block {
        record.wait = observed.ctx.wait_info.clone();
        record.park_cause = observed.park_cause;
    } else if draft.clear_wait || draft.to != NodeState::Waiting {
        record.wait = None;
        record.park_cause = None;
    }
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

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    #[test]
    fn transitions_delegate_to_core_sm_and_reject_illegal_edges() {
        let rec = sample_record(NodeState::Active);
        let id = rec.run_id.clone();
        let mut table = table_with(rec);

        let verifying = apply(&mut table, &id, 1, NodeEvent::NormalTurnEnd, &Observed { now_ms: 2000, ..Default::default() })
            .expect("Active -> Verifying");
        assert_eq!(verifying.state, NodeState::Verifying);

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
                ctx: NodeTransitionContext { actor_agent_uuid: Some(id.clone()), ..Default::default() },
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
        assert_eq!(completed.state, NodeState::Completed);
        assert_eq!(completed.outcome, Some(Outcome::Completed));
    }
}
