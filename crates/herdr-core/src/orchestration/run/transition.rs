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
    pub signer_run_id: Option<String>,
    pub signer_work_role: Option<String>,
    pub snapshot_sha256: Option<String>,
    pub upstream_authorized: bool,
    pub verifier_signoff: Option<crate::orchestration::verify_state::VerifierSignoffBinding>,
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
    if node.state == NodeState::Verifying
        && matches!(event, NodeEvent::VerificationPassed | NodeEvent::Fail)
    {
        let actor = observed.ctx.actor_agent_uuid.as_deref().unwrap_or_default();
        if let Some(binding) = observed.verifier_signoff.as_ref() {
            binding.verify(
                actor,
                observed.signer_run_id.as_deref().unwrap_or_default(),
                observed.signer_work_role.as_deref(),
                observed.snapshot_sha256.as_deref(),
                &observed.dirty_paths,
                observed.upstream_authorized,
            )?;
        } else if event == NodeEvent::VerificationPassed {
            crate::orchestration::verify_state::guard_signoff(&record.agent_uuid, actor, &observed.dirty_paths)?;
            crate::orchestration::verify_state::check_not_code_writer(actor, &observed.code_writers)?;
        }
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
    crate::orchestration::core_sm::reject_unresolved_decision_cursor(&node, event)?;
    if node.attempt != current.attempt {
        return Err(RpcError::new(
            KIND_PRECONDITION,
            format!("run {run_id} attempt {attempt} is not the Node current attempt {}", node.attempt),
            "inspect the current execution rather than mutating an old attempt",
        ));
    }
    if node.state == NodeState::Waiting && matches!(event, NodeEvent::HumanPause | NodeEvent::RequirementsChanged) {
        if event == NodeEvent::RequirementsChanged
            && let Some(wait) = node.wait.as_ref()
        {
            store.record_pause(&node, event, wait, observed.now_ms)?;
        }
        return Ok(current);
    }
    let mut effective = if event == NodeEvent::SignalReady {
        let wait = node.wait.clone().ok_or_else(|| {
            RpcError::new(
                KIND_PRECONDITION,
                format!("run {run_id} SignalReady requires a waiting node"),
                "resume only a node that is currently Waiting",
            )
        })?;
        let mut owned = observed.clone();
        owned.ctx.wait_info = Some(wait.clone());
        owned.ctx.release_record_matches = store.release_record_matches(&node.node_uuid, &wait, &owned.ctx);
        owned
    } else {
        observed.clone()
    };
    if node.state == NodeState::Verifying
        && matches!(event, NodeEvent::VerificationPassed | NodeEvent::Fail)
    {
        effective.verifier_signoff = store.verifier_signoff_binding(&node.node_uuid)?;
    }
    let draft = step(&current, &node, event, &effective)?;
    if matches!(event, NodeEvent::Block | NodeEvent::HumanPause | NodeEvent::RequirementsChanged)
        && let Some(info) = effective.ctx.wait_info.as_mut()
        && info.needs_you_id.is_none()
        && crate::orchestration::types::WakeEventKind::for_wait(info.wait_cause).is_some()
    {
        info.needs_you_id = Some(store.allocate_needs_you_id());
    }
    if event == NodeEvent::Block
        && let Some(id) = effective.ctx.wait_info.as_ref().and_then(|w| w.needs_you_id.as_deref())
    {
        crate::orchestration::handles::parse_needs_you_id(id)?;
    }
    let from = node.state;
    let old_wait = node.wait.clone();
    let mut next = current.clone();
    apply_edge_to(&mut next, from, event, &draft, &effective);
    if event == NodeEvent::Block
        && let Some(wait) = effective.ctx.wait_info.as_ref()
    {
        store.validate_wake(&node.node_uuid, wait, effective.ctx.wake.as_ref())?;
    }
    store.put_run(next.clone())?;
    let mut next_node = node;
    next_node.state = draft.to;
    if matches!(event, NodeEvent::Block | NodeEvent::HumanPause | NodeEvent::RequirementsChanged) {
        let wait = effective.ctx.wait_info.clone();
        next_node.wait = wait.clone();
        if event == NodeEvent::Block {
            next_node.park_cause = effective.park_cause;
            if let Some(wait) = wait.as_ref() {
                store.record_wake(&next_node, wait, effective.ctx.wake.as_ref(), effective.now_ms)?;
            }
        } else {
            next_node.park_cause = None;
            if let Some(wait) = wait.as_ref() {
                store.record_pause(&next_node, event, wait, effective.now_ms)?;
            }
        }
    } else if draft.clear_wait || draft.to != NodeState::Waiting {
        next_node.wait = None;
        next_node.park_cause = None;
    }
    if event == NodeEvent::Cancel {
        next_node.wait = None;
        next_node.park_cause = None;
    }
    if event == NodeEvent::SignalReady
        && let Some(wait) = old_wait.as_ref()
    {
        store.record_release(&next_node, wait, effective.now_ms)?;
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
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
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

    #[test]
    fn block_allocates_needs_you_id_only_for_needs_authority_waits() {
        let auth_run = sample_record(NodeState::Active);
        let auth_id = auth_run.run_id.clone();
        let mut table = store_with(auth_run, NodeState::Active);
        let auth_wait = NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
            wait_detail: "approval required".into(),
            wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
            release_event: "signal_ready".into(),
            return_point: "merge".into(),
            resume_state: crate::orchestration::core_sm::ResumeState::Active,
            needs_you_id: None,
        };
        let parked = apply(&mut table, &auth_id, 1, NodeEvent::Block, &Observed::with_wait(10, auth_wait, ParkCause::Other))
            .expect("block needs_authority");
        assert_eq!(
            table.run_wait(&parked).and_then(|w| w.needs_you_id),
            Some("needs-you-1".into())
        );
        let parked_wait = table.run_wait(&parked).unwrap();
        assert_eq!(parked_wait.return_point, "merge");
        assert_eq!(parked_wait.resume_state, crate::orchestration::core_sm::ResumeState::Active);

        let mut orphan_run = sample_record(NodeState::Active);
        orphan_run.run_id = "orphan-run".into();
        orphan_run.node_uuid = "orphan-node".into();
        orphan_run.agent_uuid = "orphan-agent".into();
        let orphan_id = orphan_run.run_id.clone();
        let mut orphan_table = store_with(orphan_run, NodeState::Active);
        let orphan_wait = NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::OrphanedObserved,
            wait_detail: "parent exited".into(),
            wait_owner: crate::orchestration::types::WaitOwner::RecoveryOwner(
                crate::orchestration::types::RecoveryOwner::Parent,
            ),
            release_event: "cancel".into(),
            return_point: "orphan_converge".into(),
            resume_state: crate::orchestration::core_sm::ResumeState::Active,
            needs_you_id: None,
        };
        let orphan_parked = apply(
            &mut orphan_table,
            &orphan_id,
            1,
            NodeEvent::Block,
            &Observed::with_wait(20, orphan_wait, ParkCause::OrphanedObserved),
        )
        .expect("block orphaned_observed");
        assert_eq!(orphan_table.run_wait(&orphan_parked).and_then(|w| w.needs_you_id), None);
        let parked_orphan_wait = orphan_table.run_wait(&orphan_parked).unwrap();
        assert_eq!(parked_orphan_wait.return_point, "orphan_converge");
        assert_eq!(parked_orphan_wait.resume_state, crate::orchestration::core_sm::ResumeState::Active);

        let bad_run = sample_record(NodeState::Active);
        let bad_id = bad_run.run_id.clone();
        let mut bad_table = store_with(bad_run, NodeState::Active);
        let bad_wait = NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
            wait_detail: "bad link".into(),
            wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
            release_event: "signal_ready".into(),
            return_point: "merge".into(),
            resume_state: crate::orchestration::core_sm::ResumeState::Active,
            needs_you_id: Some("ny-1".into()),
        };
        let err = apply(&mut bad_table, &bad_id, 1, NodeEvent::Block, &Observed::with_wait(30, bad_wait, ParkCause::Other))
            .expect_err("malformed pre-populated needs_you_id must be rejected");
        assert_eq!(err.kind, "invalid_params");
        assert_eq!(bad_table.run_state(bad_table.run_by_uuid(&bad_id).unwrap()), NodeState::Active);

        let preset_wait = NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
            wait_detail: "prelinked".into(),
            wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
            release_event: "signal_ready".into(),
            return_point: "merge".into(),
            resume_state: crate::orchestration::core_sm::ResumeState::Active,
            needs_you_id: Some("needs-you-5".into()),
        };
        let preset_parked =
            apply(&mut bad_table, &bad_id, 1, NodeEvent::Block, &Observed::with_wait(31, preset_wait, ParkCause::Other))
                .expect("valid pre-populated needs_you_id accepted");
        assert_eq!(bad_table.run_wait(&preset_parked).and_then(|w| w.needs_you_id), Some("needs-you-5".into()));
    }
}
