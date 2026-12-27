use super::tests::{node, scratch};
use super::*;
use crate::orchestration::core_sm::{
    KIND_INVALID_TRANSITION, NodeEvent, NodeState, NodeTransitionContext, NodeWaitInfo, ResumeState,
};
use crate::orchestration::types::{
    ConfirmationStatus, PauseKind, RecoveryOwner, ReleaseKind, ReleaseRecord, ScopeConfirmation, WaitOwner, WaitReason,
    WakeDraft, WakeOption,
};

fn wait(cause: WaitReason, owner: WaitOwner, resume_state: ResumeState, detail: &str) -> NodeWaitInfo {
    NodeWaitInfo {
        wait_cause: cause,
        wait_detail: detail.into(),
        wait_owner: owner,
        release_event: if cause == WaitReason::OrphanedObserved { "cancel".into() } else { "signal_ready".into() },
        return_point: "test".into(),
        resume_state,
        needs_you_id: None,
    }
}

fn confirmation(token: &str, node_uuid: &str, version: &str, expires_at_ms: u64) -> ScopeConfirmation {
    ScopeConfirmation {
        token: token.into(),
        node_uuid: node_uuid.into(),
        scope_version: version.into(),
        confirmer: WaitOwner::Human("alice".into()),
        confirmed_ms: 1_000,
        expires_at_ms,
        status: ConfirmationStatus::Active,
        expired_ms: None,
        consumed_ms: None,
    }
}

#[test]
fn typed_wait_fields_reject_invalid_shapes_and_parse_wire_owners_at_the_boundary() {
    let valid = wait(WaitReason::NeedsAuthority, WaitOwner::Human("alice".into()), ResumeState::Active, "approve");
    assert!(valid.validate().is_ok());
    assert_eq!(serde_json::to_value(&valid.wait_owner).unwrap(), serde_json::json!("human:alice"));

    let parsed: WaitOwner = serde_json::from_value(serde_json::json!("agent:agent-1")).unwrap();
    assert_eq!(parsed, WaitOwner::Agent("agent-1".into()));
    assert_eq!(parsed.as_wire(), "agent:agent-1");
    for rejected in ["owner", "human:", "agent:", "bogus:alice", "parent:alice"] {
        assert!(serde_json::from_value::<WaitOwner>(serde_json::json!(rejected)).is_err(), "{rejected}");
    }

    let recovery_wake = wait(
        WaitReason::NeedsAuthority,
        WaitOwner::RecoveryOwner(RecoveryOwner::Authority),
        ResumeState::Active,
        "approve",
    );
    assert_eq!(recovery_wake.validate().unwrap_err().kind, "invalid_params");

    let bad_release = NodeWaitInfo { release_event: "write_scope_decision".into(), ..valid.clone() };
    assert_eq!(bad_release.validate().unwrap_err().kind, "invalid_params");
    let blank_return = NodeWaitInfo { return_point: "  ".into(), ..valid.clone() };
    assert_eq!(blank_return.validate().unwrap_err().kind, "invalid_params");
}

#[test]
fn malformed_persisted_waits_fail_closed_on_load() {
    let dir = scratch("human-attention-malformed");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store
        .apply_block(
            "n1",
            WaitReason::NeedsInfo,
            &WaitOwner::Human("alice".into()),
            "missing detail",
            "execute",
            None,
            1_000,
        )
        .unwrap();
    store.save(&dir).unwrap();

    for (field, value) in [
        ("wait_owner", serde_json::json!("not-an-owner")),
        ("wait_cause", serde_json::json!("unknown_cause")),
        ("release_event", serde_json::json!("bogus")),
    ] {
        let mut raw = serde_json::to_value(store.state()).unwrap();
        raw["nodes"]["n1"]["wait"][field] = value;
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&raw).unwrap()).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED, "{field}");
    }

    let mut raw = serde_json::to_value(store.state()).unwrap();
    raw["nodes"]["n1"]["wait"].as_object_mut().unwrap().remove("resume_state");
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&raw).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let mut raw = serde_json::to_value(store.state()).unwrap();
    raw["nodes"]["n1"]["wait"] = serde_json::Value::Null;
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&raw).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let mut raw = serde_json::to_value(store.state()).unwrap();
    raw["nodes"]["n1"]["state"] = serde_json::json!("active");
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&raw).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn human_pause_is_idempotent_and_records_resume_state() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Pending)).unwrap();
    let paused = store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "review scope", 1_000).unwrap();
    assert_eq!(paused.state, NodeState::Waiting);
    assert_eq!(paused.revision, 1);
    let wait = paused.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::PausedByHuman);
    assert_eq!(wait.wait_owner, WaitOwner::Human("alice".into()));
    assert_eq!(wait.resume_state, ResumeState::Pending);
    assert_eq!(store.pause_records_for("n1").len(), 1);
    assert_eq!(store.pause_records_for("n1")[0].event, PauseKind::HumanPause);

    let repeated = store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "different text", 2_000).unwrap();
    assert_eq!(repeated.revision, 1);
    assert_eq!(repeated.wait, paused.wait);
    assert_eq!(store.pause_records_for("n1").len(), 1);

    let mut terminal = CoreStore::empty();
    terminal.insert_node(node("done", NodeState::Completed)).unwrap();
    assert_eq!(
        terminal.apply_human_pause("done", &WaitOwner::Human("alice".into()), "", 1_000).unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
}

#[test]
fn requirements_change_on_a_waiting_node_appends_only_the_change_record() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store
        .apply_block(
            "n1",
            WaitReason::NeedsAuthority,
            &WaitOwner::Human("owner".into()),
            "approve merge",
            "merge",
            None,
            1_000,
        )
        .unwrap();
    let before = store.state().nodes["n1"].clone();
    let after =
        store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope narrowed", 2_000).unwrap();
    assert_eq!(after.state, NodeState::Waiting);
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.wait, before.wait);
    let records = store.pause_records_for("n1");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event, PauseKind::RequirementsChanged);
    assert_eq!(records[0].principal, WaitOwner::Human("alice".into()));
}

#[test]
fn block_and_signal_ready_resume_to_the_recorded_state_after_release_evidence() {
    for (state, resume) in [
        (NodeState::Ready, ResumeState::Ready),
        (NodeState::Active, ResumeState::Active),
        (NodeState::Verifying, ResumeState::Verifying),
    ] {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", state)).unwrap();
        let paused = store
            .apply_block(
                "n1",
                WaitReason::NeedsInfo,
                &WaitOwner::Human("alice".into()),
                "need the missing spec",
                "verify",
                None,
                1_000,
            )
            .unwrap();
        assert_eq!(paused.state, NodeState::Waiting);
        assert_eq!(paused.wait.as_ref().unwrap().resume_state, resume);

        let err = store
            .tx_node_event(
                "n1",
                NodeEvent::SignalReady,
                &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
            )
            .unwrap_err();
        assert_eq!(err.kind, KIND_INVALID_TRANSITION);
        assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);

        store.record_release_event("n1", ReleaseKind::InfoSupplied, &WaitOwner::Human("alice".into()), 2_000).unwrap();
        let resumed = store
            .tx_node_event(
                "n1",
                NodeEvent::SignalReady,
                &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
            )
            .unwrap();
        assert_eq!(resumed.state, resume.node_state());
        assert!(resumed.wait.is_none());
        let records = store.release_records_for("n1");
        assert!(records.iter().any(|record| record.event == ReleaseKind::InfoSupplied));
        assert_eq!(records.last().unwrap().event, ReleaseKind::Resumed);
    }
}

#[test]
fn block_from_pending_is_rejected_and_paused_nodes_resume_to_pending() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Pending)).unwrap();
    assert_eq!(
        store
            .apply_block(
                "n1",
                WaitReason::NeedsInfo,
                &WaitOwner::Human("alice".into()),
                "missing",
                "deps",
                None,
                1_000,
            )
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause pending", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-pending", "n1", "v1", 5_000)).unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-pending"), 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Pending);
    assert!(resumed.wait.is_none());
    assert_eq!(store.scope_confirmation("c-pending").unwrap().status, ConfirmationStatus::Consumed);
}

#[test]
fn signoff_rejection_resumes_to_verifying_and_never_requires_verification_failed() {
    let mut store = CoreStore::empty();
    let mut row = node("n1", NodeState::Verifying);
    row.code_writers.insert("writer-1".into());
    store.insert_node(row).unwrap();
    store
        .apply_block(
            "n1",
            WaitReason::NeedsSignoff,
            &WaitOwner::Human("reviewer".into()),
            "sign off",
            "verify",
            None,
            1_000,
        )
        .unwrap();
    assert_eq!(
        store
            .record_release_event("n1", ReleaseKind::SignoffRejected, &WaitOwner::Agent("writer-1".into()), 2_000,)
            .unwrap_err()
            .kind,
        crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED
    );
    store
        .record_release_event("n1", ReleaseKind::SignoffRejected, &WaitOwner::Human("reviewer".into()), 2_000)
        .unwrap();
    let verifying = store
        .tx_node_event(
            "n1",
            NodeEvent::SignalReady,
            &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(verifying.state, NodeState::Verifying);
    let failed = store.tx_node_event("n1", NodeEvent::Fail, &NodeTransitionContext::default()).unwrap();
    assert_eq!(failed.state, NodeState::Failed);
    assert_eq!(
        store.tx_node_event("n1", NodeEvent::Fail, &NodeTransitionContext::default()).unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
}

#[test]
fn wake_payloads_carry_five_fields_and_persist_in_the_single_snapshot() {
    let dir = scratch("human-attention-wake");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    let wake = WakeDraft {
        question: "May the executor merge?".into(),
        basis: "the change passed acceptance and review".into(),
        options: vec![
            WakeOption { id: "approve".into(), label: "Approve".into(), impact: "merge proceeds".into() },
            WakeOption { id: "deny".into(), label: "Deny".into(), impact: "merge stops".into() },
        ],
        recommendation: "approve after the diff review".into(),
        impact: "the branch lands on main".into(),
    };
    store
        .apply_block(
            "n1",
            WaitReason::NeedsAuthority,
            &WaitOwner::Human("alice".into()),
            "approve merge",
            "merge",
            Some(wake.clone()),
            1_000,
        )
        .unwrap();
    let payloads = store.wake_payloads_for("n1");
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].question, wake.question);
    assert_eq!(payloads[0].basis, wake.basis);
    assert_eq!(payloads[0].options, wake.options);
    assert_eq!(payloads[0].recommendation, wake.recommendation);
    assert_eq!(payloads[0].impact, wake.impact);
    assert_eq!(payloads[0].node_uuid, "n1");

    store.save(&dir).unwrap();
    let disk = std::fs::read(dir.join(CORE_STATE_FILE)).unwrap();
    let raw: serde_json::Value = serde_json::from_slice(&disk).unwrap();
    assert_eq!(raw["wake_payloads"].as_array().unwrap().len(), 1);
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.wake_payloads_for("n1"), payloads);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn non_waking_waits_do_not_create_wake_payloads() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    assert!(store.wake_payloads_for("n1").is_empty());
}

#[test]
fn expired_and_superseded_confirmations_reject_old_tokens_and_mark_expired() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-old", "n1", "v1", 2_000)).unwrap();
    assert_eq!(store.resume_paused_node("n1", Some("c-old"), 2_000).unwrap_err().kind, KIND_CONFIRMATION_EXPIRED);
    assert_eq!(store.scope_confirmation("c-old").unwrap().status, ConfirmationStatus::Expired);
    assert!(store.scope_confirmation("c-old").unwrap().expired_ms.is_some());
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);

    let mut superseded = CoreStore::empty();
    superseded.insert_node(node("n2", NodeState::Ready)).unwrap();
    superseded.apply_human_pause("n2", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    superseded.record_scope_confirmation(confirmation("c-v1", "n2", "v1", 9_000)).unwrap();
    superseded.record_scope_confirmation(confirmation("c-v2", "n2", "v2", 9_000)).unwrap();
    assert_eq!(superseded.scope_confirmation("c-v1").unwrap().status, ConfirmationStatus::Expired);
    assert_eq!(superseded.resume_paused_node("n2", Some("c-v1"), 2_000).unwrap_err().kind, KIND_CONFIRMATION_EXPIRED);
    assert_eq!(superseded.scope_confirmation("c-v2").unwrap().status, ConfirmationStatus::Active);
    let resumed = superseded.resume_paused_node("n2", Some("c-v2"), 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Ready);
    assert_eq!(superseded.scope_confirmation("c-v2").unwrap().status, ConfirmationStatus::Consumed);
}

#[test]
fn release_records_are_bounded_at_thirty_two_per_node() {
    let dir = scratch("human-attention-cap");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    for index in 0..40u64 {
        store.push_release_record(
            "n1",
            ReleaseRecord {
                event: ReleaseKind::InfoSupplied,
                principal: WaitOwner::Human("alice".into()),
                wait_id: format!("w-{index}"),
                recorded_ms: index,
            },
        );
    }
    let records = store.release_records_for("n1");
    assert_eq!(records.len(), NODE_RECORD_LIMIT);
    assert_eq!(records.first().unwrap().wait_id, "w-8");
    assert_eq!(records.last().unwrap().wait_id, "w-39");
    store.save(&dir).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap().release_records_for("n1").len(), NODE_RECORD_LIMIT);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn paused_nodes_survive_restart_without_auto_resume() {
    let dir = scratch("human-attention-restart");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "human pause", 1_000).unwrap();
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "requirements changed", 2_000).unwrap();
    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    let row = &loaded.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert_eq!(row.wait.as_ref().unwrap().resume_state, ResumeState::Active);
    assert_eq!(loaded.pause_records_for("n1").len(), 2);
    std::fs::remove_dir_all(dir).unwrap();
}
