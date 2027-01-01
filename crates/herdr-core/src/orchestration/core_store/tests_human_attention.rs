use super::tests::{node, scratch};
use super::*;
use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
};
use crate::orchestration::core_sm::{
    KIND_INVALID_TRANSITION, NodeEvent, NodeState, NodeTransitionContext, NodeWaitInfo, ResumeState, RuntimeEdgeKind,
};
use crate::orchestration::types::{
    ConfirmationStatus, PauseKind, RecoveryOwner, ReleaseKind, ReleaseRecord, ScopeConfirmation, WaitOwner, WaitReason,
    WakeDraft, WakeEventKind, WakeOption,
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

fn run_for_node(node_uuid: &str, acceptance: &[&str]) -> crate::orchestration::run::Run {
    let mut run = crate::orchestration::run::sample_record(NodeState::Active);
    run.run_id = format!("run-{node_uuid}");
    run.node_uuid = node_uuid.into();
    run.agent_uuid = "agent-1".into();
    run.attempt = 1;
    run.acceptance = acceptance.iter().map(|item| (*item).to_string()).collect();
    run.evidence =
        crate::orchestration::run::Evidence { recorded: true, commit: Some("abc123".into()), recorded_ms: Some(500) };
    run
}

fn agent_grant(grant_id: &str, agent_uuid: &str) -> PermissionGrant {
    PermissionGrant {
        grant_id: grant_id.into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: Principal::Agent(agent_uuid.into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![PermissionRule::new("code:write", "*", PermissionTier::Allow)],
        expires_at_ms: Some(10_000),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    }
}

fn authority_with_grant(agent_uuid: &str) -> AuthorityStore {
    let mut authority = AuthorityStore::new();
    authority.insert_root_grant(agent_grant(&format!("grant-{agent_uuid}"), agent_uuid)).unwrap();
    authority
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
    raw["nodes"]["n1"]["wait"].as_object_mut().unwrap().remove("wait_owner");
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
fn human_pause_on_a_waiting_node_updates_wait_and_records_pause() {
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
    assert_eq!(repeated.revision, 2);
    let wait = repeated.wait.as_ref().unwrap();
    assert_eq!(wait.wait_detail, "different text");
    assert_eq!(wait.resume_state, ResumeState::Pending);
    assert_eq!(store.pause_records_for("n1").len(), 2);

    let mut terminal = CoreStore::empty();
    terminal.insert_node(node("done", NodeState::Completed)).unwrap();
    assert_eq!(
        terminal.apply_human_pause("done", &WaitOwner::Human("alice".into()), "", 1_000).unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
}

#[test]
fn requirements_change_on_a_waiting_node_updates_wait_and_records_change() {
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
    assert_eq!(after.revision, before.revision + 1);
    let wait = after.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::PausedByHuman);
    assert_eq!(wait.wait_detail, "scope narrowed");
    assert_eq!(wait.resume_state, before.wait.as_ref().unwrap().resume_state);
    let records = store.pause_records_for("n1");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].event, PauseKind::RequirementsChanged);
    assert_eq!(records[0].principal, WaitOwner::Human("alice".into()));
}

#[test]
fn unaffected_nodes_keep_running_during_a_requirements_change() {
    let mut store = CoreStore::empty();
    store.insert_node(node("affected", NodeState::Active)).unwrap();
    store.insert_node(node("unaffected", NodeState::Active)).unwrap();
    let paused = store
        .apply_requirements_change("affected", &WaitOwner::Human("alice".into()), "scope narrowed", 1_000)
        .unwrap();
    assert_eq!(paused.state, NodeState::Waiting);
    assert_eq!(paused.wait.as_ref().unwrap().resume_state, ResumeState::Active);
    let untouched = &store.state().nodes["unaffected"];
    assert_eq!(untouched.state, NodeState::Active);
    assert!(untouched.wait.is_none());
    assert!(store.pause_records_for("unaffected").is_empty());
    assert_eq!(store.pause_records_for("affected").len(), 1);
}

#[test]
fn fully_valid_confirmation_resumes_without_invalidation_and_keeps_evidence() {
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-empty", "n1", "v2", 9_000)).unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-empty"), &authority, 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
    assert!(resumed.wait.is_none());
    assert!(store.scope_invalidations_for("c-empty").is_empty());
    assert!(store.invalidated_items_for_node("n1").is_empty());
    assert_eq!(store.state().runs.get(&run.run_id), Some(&run));
    assert_eq!(store.pause_records_for("n1").len(), 1);
}

#[test]
fn partial_invalidation_resumes_with_the_invalidated_items_and_keeps_history() {
    let dir = scratch("human-attention-partial-invalidation");
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b", "cargo test c"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope narrowed", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-partial", "n1", "v2", 9_000),
            vec!["cargo test b".into()],
        )
        .unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-partial"), &authority, 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
    assert!(resumed.wait.is_none());
    assert_eq!(store.scope_invalidations_for("c-partial"), vec!["cargo test b".to_string()]);
    assert_eq!(store.invalidated_items_for_node("n1"), vec!["cargo test b".to_string()]);
    assert_eq!(store.state().runs.get(&run.run_id), Some(&run));
    assert_eq!(store.pause_records_for("n1").len(), 1);
    let releases = store.release_records_for("n1");
    assert!(releases.iter().any(|record| record.event == ReleaseKind::ScopeConfirmed));
    assert!(releases.iter().any(|record| record.event == ReleaseKind::Resumed));
    assert_eq!(store.scope_confirmation("c-partial").unwrap().status, ConfirmationStatus::Consumed);
    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.scope_invalidations_for("c-partial"), vec!["cargo test b".to_string()]);
    assert_eq!(loaded.invalidated_items_for_node("n1"), vec!["cargo test b".to_string()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn full_invalidation_cancels_and_preserves_evidence() {
    let dir = scratch("human-attention-full-invalidation");
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope replaced", 1_000).unwrap();
    let before = store.state().nodes["n1"].clone();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-full", "n1", "v2", 9_000),
            vec!["cargo test b".into(), "cargo test a".into()],
        )
        .unwrap();
    assert_eq!(store.scope_invalidations_for("c-full"), vec!["cargo test a".to_string(), "cargo test b".to_string()]);
    let cancelled = store.resume_paused_node("n1", Some("c-full"), &authority, 2_000).unwrap();
    assert_eq!(cancelled.state, NodeState::Cancelled);
    assert!(cancelled.wait.is_none());
    assert_eq!(cancelled.title, before.title);
    assert_eq!(cancelled.summary, before.summary);
    assert_eq!(store.state().runs.get(&run.run_id), Some(&run));
    assert_eq!(store.pause_records_for("n1").len(), 1);
    assert!(store.release_records_for("n1").iter().any(|record| record.event == ReleaseKind::ScopeConfirmed));
    assert_eq!(store.scope_confirmation("c-full").unwrap().status, ConfirmationStatus::Consumed);
    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.state().nodes["n1"].state, NodeState::Cancelled);
    assert_eq!(loaded.state().runs.get(&run.run_id), Some(&run));
    assert_eq!(loaded.invalidated_items_for_node("n1"), vec!["cargo test a".to_string(), "cargo test b".to_string()]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn invalidation_set_must_match_the_current_acceptance_items() {
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    crate::orchestration::run::test_add_run(&mut store, run_for_node("n1", &["cargo test a"]), NodeState::Active);
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    for items in [
        vec!["missing".to_string()],
        vec!["cargo test a".to_string(), "cargo test a".to_string()],
        vec![" ".to_string()],
    ] {
        let err = store
            .record_scope_confirmation_with_invalidations(confirmation("c-bad", "n1", "v2", 9_000), items)
            .unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        assert!(store.scope_confirmation("c-bad").is_none());
    }
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(
        store.resume_paused_node("n1", Some("c-bad"), &authority, 2_000).unwrap_err().kind,
        KIND_CONFIRMATION_NOT_FOUND
    );
}

#[test]
fn persisted_scope_invalidations_fail_closed_when_inconsistent() {
    let dir = scratch("human-attention-invalid-invalidation");
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut store, run_for_node("n1", &["cargo test a"]), NodeState::Active);
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c1", "n1", "v2", 9_000),
            vec!["cargo test a".into()],
        )
        .unwrap();
    store.save(&dir).unwrap();

    let mut duplicated = serde_json::to_value(store.state()).unwrap();
    duplicated["scope_invalidations"]["c1"] = serde_json::json!(["cargo test a", "cargo test a"]);
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&duplicated).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let mut orphaned = serde_json::to_value(store.state()).unwrap();
    orphaned["scope_invalidations"]["missing-token"] = serde_json::json!(["cargo test a"]);
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&orphaned).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn expired_confirmation_blocks_resume_after_valid_scope_and_invalidation_checks() {
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.insert_node(node("dep", NodeState::Completed)).unwrap();
    store.append_typed_edge(RuntimeEdgeKind::DependsOn, "n1", "dep", "test:dep").unwrap();
    store.state_mut().task_write_claims.insert(
        "n1".into(),
        TaskWriteClaim {
            node_uuid: "n1".into(),
            agent_uuid: "agent-1".into(),
            visible_handle: "agent-1".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 2,
            scopes: Vec::new(),
            upstream_can_manage: false,
            scope_state_unknown: false,
        },
    );
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope narrowed", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-expired", "n1", "2", 2_000),
            vec!["cargo test b".into()],
        )
        .unwrap();
    assert_eq!(
        store.resume_paused_node("n1", Some("c-expired"), &authority, 2_000).unwrap_err().kind,
        KIND_CONFIRMATION_EXPIRED
    );
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().resume_state, ResumeState::Active);
    assert_eq!(store.scope_confirmation("c-expired").unwrap().status, ConfirmationStatus::Expired);
    assert_eq!(store.scope_confirmation("c-expired").unwrap().expired_ms, Some(2_000));
    assert_eq!(store.scope_invalidations_for("c-expired"), vec!["cargo test b".to_string()]);
    assert!(store.release_records_for("n1").is_empty());
    assert_eq!(store.state().runs.get(&run.run_id), Some(&run));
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
    let resumed = store.resume_paused_node("n1", Some("c-pending"), &AuthorityStore::new(), 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Pending);
    assert!(resumed.wait.is_none());
    assert_eq!(store.scope_confirmation("c-pending").unwrap().status, ConfirmationStatus::Consumed);
}

#[test]
fn matching_release_record_without_revalidation_keeps_the_node_waiting() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store
        .apply_block(
            "n1",
            WaitReason::NeedsInfo,
            &WaitOwner::Human("alice".into()),
            "missing info",
            "execute",
            None,
            1_000,
        )
        .unwrap();
    store.record_release_event("n1", ReleaseKind::InfoSupplied, &WaitOwner::Human("alice".into()), 2_000).unwrap();
    let before = store.state().nodes["n1"].clone();
    let err = store.tx_node_event("n1", NodeEvent::SignalReady, &NodeTransitionContext::default()).unwrap_err();
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);
    let after = &store.state().nodes["n1"];
    assert_eq!(after.state, NodeState::Waiting);
    assert_eq!(after.wait, before.wait);
    assert_eq!(after.revision, before.revision);
    assert_eq!(store.release_records_for("n1").len(), 1);
}

#[test]
fn signoff_granted_releases_to_verifying_and_passes_the_existing_verification_gate() {
    let mut store = CoreStore::empty();
    let run = run_for_node("n1", &["cargo test a"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Verifying);
    store.state_mut().nodes.get_mut("n1").unwrap().code_writers.insert("writer-1".into());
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
    store.record_release_event("n1", ReleaseKind::SignoffGranted, &WaitOwner::Human("reviewer".into()), 2_000).unwrap();
    let verifying = store
        .tx_node_event(
            "n1",
            NodeEvent::SignalReady,
            &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(verifying.state, NodeState::Verifying);
    assert!(verifying.wait.is_none());
    let self_sign = crate::orchestration::run::transition::apply(
        &mut store,
        &run.run_id,
        1,
        NodeEvent::VerificationPassed,
        &crate::orchestration::run::transition::Observed {
            now_ms: 3_000,
            ctx: NodeTransitionContext { actor_agent_uuid: Some("writer-1".into()), ..Default::default() },
            code_writers: ["writer-1".to_string()].into_iter().collect(),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(self_sign.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Verifying);
    crate::orchestration::run::transition::apply(
        &mut store,
        &run.run_id,
        1,
        NodeEvent::VerificationPassed,
        &crate::orchestration::run::transition::Observed {
            now_ms: 3_100,
            ctx: NodeTransitionContext { actor_agent_uuid: Some("verifier-1".into()), ..Default::default() },
            code_writers: ["writer-1".to_string()].into_iter().collect(),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(store.state().nodes["n1"].state, NodeState::Completed);
    assert!(store.state().nodes["n1"].wait.is_none());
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
    assert_eq!(
        store.resume_paused_node("n1", Some("c-old"), &AuthorityStore::new(), 2_000).unwrap_err().kind,
        KIND_CONFIRMATION_EXPIRED
    );
    assert_eq!(store.scope_confirmation("c-old").unwrap().status, ConfirmationStatus::Expired);
    assert!(store.scope_confirmation("c-old").unwrap().expired_ms.is_some());
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);

    let mut superseded = CoreStore::empty();
    superseded.insert_node(node("n2", NodeState::Ready)).unwrap();
    superseded.apply_human_pause("n2", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    superseded.record_scope_confirmation(confirmation("c-v1", "n2", "v1", 9_000)).unwrap();
    superseded.record_scope_confirmation(confirmation("c-v2", "n2", "v2", 9_000)).unwrap();
    assert_eq!(superseded.scope_confirmation("c-v1").unwrap().status, ConfirmationStatus::Expired);
    assert_eq!(
        superseded.resume_paused_node("n2", Some("c-v1"), &AuthorityStore::new(), 2_000).unwrap_err().kind,
        KIND_CONFIRMATION_EXPIRED
    );
    assert_eq!(superseded.scope_confirmation("c-v2").unwrap().status, ConfirmationStatus::Active);
    let resumed = superseded.resume_paused_node("n2", Some("c-v2"), &AuthorityStore::new(), 2_000).unwrap();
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

#[test]
fn missing_or_unsatisfiable_acceptance_dependency_blocks_resume() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("dep", NodeState::Failed)).unwrap();
    store.append_typed_edge(RuntimeEdgeKind::DependsOn, "n1", "dep", "test:dep").unwrap();
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-dep", "n1", "v2", 9_000)).unwrap();
    let err = store.resume_paused_node("n1", Some("c-dep"), &AuthorityStore::new(), 2_000).unwrap_err();
    assert_eq!(err.kind, KIND_ACCEPTANCE_DEPENDENCY_MISSING);
    assert!(err.message.contains("dep"), "{}", err.message);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.scope_confirmation("c-dep").unwrap().status, ConfirmationStatus::Active);

    store.state_mut().nodes.get_mut("dep").unwrap().state = NodeState::Completed;
    let resumed = store.resume_paused_node("n1", Some("c-dep"), &AuthorityStore::new(), 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
}

#[test]
fn missing_acceptance_dependency_edge_target_blocks_resume() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("dep", NodeState::Completed)).unwrap();
    store.append_typed_edge(RuntimeEdgeKind::DependsOn, "n1", "dep", "test:dep").unwrap();
    store.state_mut().nodes.remove("dep");
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-missing", "n1", "v2", 9_000)).unwrap();
    let err = store.resume_paused_node("n1", Some("c-missing"), &AuthorityStore::new(), 2_000).unwrap_err();
    assert_eq!(err.kind, KIND_ACCEPTANCE_DEPENDENCY_MISSING);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
}

#[test]
fn scope_confirmation_version_must_match_the_current_claim_version() {
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.state_mut().task_write_claims.insert(
        "n1".into(),
        TaskWriteClaim {
            node_uuid: "n1".into(),
            agent_uuid: "agent-1".into(),
            visible_handle: "agent-1".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 3,
            scopes: Vec::new(),
            upstream_can_manage: false,
            scope_state_unknown: false,
        },
    );
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-stale", "n1", "2", 9_000)).unwrap();
    let err = store.resume_paused_node("n1", Some("c-stale"), &authority, 2_000).unwrap_err();
    assert_eq!(err.kind, KIND_SCOPE_VERSION_MISMATCH);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.scope_confirmation("c-stale").unwrap().status, ConfirmationStatus::Active);

    store.record_scope_confirmation(confirmation("c-current", "n1", "3", 9_000)).unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-current"), &authority, 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
}

#[test]
fn revoked_grant_blocks_resume_until_the_agent_has_an_active_grant() {
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(
        &mut store,
        run_for_node("n1", &["cargo test a"]),
        NodeState::Active,
    );
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-revoked", "n1", "v2", 9_000)).unwrap();

    let mut authority = authority_with_grant("agent-1");
    authority.revoke_grant("grant-agent-1").unwrap();
    let err = store.resume_paused_node("n1", Some("c-revoked"), &authority, 2_000).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::authority::KIND_NEEDS_AUTHORITY);
    assert!(err.message.contains("agent-1"), "{}", err.message);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.scope_confirmation("c-revoked").unwrap().status, ConfirmationStatus::Active);
    assert!(store.release_records_for("n1").is_empty());

    authority.insert_root_grant(agent_grant("grant-agent-1-renewed", "agent-1")).unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-revoked"), &authority, 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
    assert_eq!(store.scope_confirmation("c-revoked").unwrap().status, ConfirmationStatus::Consumed);
}

#[test]
fn cascade_revoked_parent_grant_blocks_resume() {
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(
        &mut store,
        run_for_node("n1", &["cargo test a"]),
        NodeState::Active,
    );
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-cascade", "n1", "v2", 9_000)).unwrap();

    let mut authority = AuthorityStore::new();
    authority
        .insert_root_grant(PermissionGrant {
            grant_id: "grant-owner".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Human("lead".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new("code:write", "*", PermissionTier::Allow)],
            expires_at_ms: Some(10_000),
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        })
        .unwrap();
    authority
        .issue_derived_grant(
            PermissionGrant {
                grant_id: "grant-agent-1".into(),
                parent_grant_id: Some("grant-owner".into()),
                issuer: Principal::Human("lead".into()),
                grantee: Principal::Agent("agent-1".into()),
                domain: AuthorityDomain::ScopedGrant,
                rules: vec![PermissionRule::new("code:write", "crates", PermissionTier::Allow)],
                expires_at_ms: Some(9_000),
                budget_limit: None,
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: None,
                source: None,
                content_digest: None,
            },
            1_000,
        )
        .unwrap();
    assert_eq!(
        authority.snapshot_for(&Principal::Agent("agent-1".into()), 2_000).active_grant_ids,
        vec!["grant-agent-1".to_string()]
    );

    authority.revoke_grant("grant-owner").unwrap();
    assert!(authority.snapshot_for(&Principal::Agent("agent-1".into()), 2_000).active_grant_ids.is_empty());
    let err = store.resume_paused_node("n1", Some("c-cascade"), &authority, 2_000).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::authority::KIND_NEEDS_AUTHORITY);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.scope_confirmation("c-cascade").unwrap().status, ConfirmationStatus::Active);
    assert!(store.release_records_for("n1").is_empty());
}

#[test]
fn expired_grant_blocks_resume_while_confirmation_remains_active() {
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(
        &mut store,
        run_for_node("n1", &["cargo test a"]),
        NodeState::Active,
    );
    store.apply_human_pause("n1", &WaitOwner::Human("alice".into()), "pause", 1_000).unwrap();
    store.record_scope_confirmation(confirmation("c-grant-exp", "n1", "v2", 15_000)).unwrap();

    let authority = authority_with_grant("agent-1");
    let err = store.resume_paused_node("n1", Some("c-grant-exp"), &authority, 10_000).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::authority::KIND_NEEDS_AUTHORITY);
    assert!(err.message.contains("agent-1"), "{}", err.message);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);
    assert_eq!(store.scope_confirmation("c-grant-exp").unwrap().status, ConfirmationStatus::Active);
    assert!(store.release_records_for("n1").is_empty());
}

#[test]
fn release_records_cannot_be_rewritten_or_replaced_by_a_different_principal() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store
        .apply_block(
            "n1",
            WaitReason::NeedsInfo,
            &WaitOwner::Human("alice".into()),
            "missing info",
            "execute",
            None,
            1_000,
        )
        .unwrap();
    store.record_release_event("n1", ReleaseKind::InfoSupplied, &WaitOwner::Human("alice".into()), 2_000).unwrap();
    let original = store.release_records_for("n1");
    assert_eq!(original.len(), 1);

    let err = store
        .record_release_event("n1", ReleaseKind::InfoSupplied, &WaitOwner::Human("bob".into()), 3_000)
        .unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert_eq!(store.release_records_for("n1"), original);

    store.record_release_event("n1", ReleaseKind::InfoSupplied, &WaitOwner::Human("alice".into()), 4_000).unwrap();
    assert_eq!(store.release_records_for("n1"), original);
}

#[test]
fn partial_invalidation_schedules_selective_redo_persists_and_clears_on_completion() {
    let dir = scratch("human-attention-selective-redo");
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b", "cargo test c"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope narrowed", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-redo", "n1", "v2", 9_000),
            vec!["cargo test c".into(), "cargo test b".into()],
        )
        .unwrap();
    let resumed = store.resume_paused_node("n1", Some("c-redo"), &authority, 2_000).unwrap();
    assert_eq!(resumed.state, NodeState::Active);
    let plan = store.selective_redo_for("n1").unwrap();
    assert_eq!(
        plan,
        SelectiveRedoPlan {
            node_uuid: "n1".into(),
            confirmation_token: "c-redo".into(),
            scope_version: "v2".into(),
            invalidated_items: vec!["cargo test b".into(), "cargo test c".into()],
            preserved_items: vec!["cargo test a".into()],
        }
    );

    store.save(&dir).unwrap();
    let mut loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.selective_redo_for("n1"), Some(plan));
    assert_eq!(loaded.complete_selective_redo_item("n1", "cargo test a").unwrap_err().kind, "invalid_params");
    assert_eq!(loaded.complete_selective_redo_item("n1", " ").unwrap_err().kind, "invalid_params");
    assert_eq!(
        loaded.complete_selective_redo_item("n1", "cargo test b").unwrap(),
        vec!["cargo test c".to_string()]
    );
    assert_eq!(
        loaded.selective_redo_for("n1").unwrap().invalidated_items,
        vec!["cargo test c".to_string()]
    );
    assert!(loaded.complete_selective_redo_item("n1", "cargo test c").unwrap().is_empty());
    assert!(loaded.selective_redo_for("n1").is_none());
    assert_eq!(loaded.state().runs.get(&run.run_id), Some(&run));
    loaded.save(&dir).unwrap();
    assert!(CoreStore::load(&dir).unwrap().selective_redo_for("n1").is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn selective_redo_clears_on_full_valid_resume_and_on_terminal_transition() {
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    crate::orchestration::run::test_add_run(
        &mut store,
        run_for_node("n1", &["cargo test a", "cargo test b"]),
        NodeState::Active,
    );
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "change 1", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-partial-1", "n1", "v2", 9_000),
            vec!["cargo test b".into()],
        )
        .unwrap();
    store.resume_paused_node("n1", Some("c-partial-1"), &authority, 2_000).unwrap();
    assert!(store.selective_redo_for("n1").is_some());

    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "change 2", 3_000).unwrap();
    store.record_scope_confirmation(confirmation("c-valid-2", "n1", "v3", 9_000)).unwrap();
    store.resume_paused_node("n1", Some("c-valid-2"), &authority, 4_000).unwrap();
    assert!(store.selective_redo_for("n1").is_none());

    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "change 3", 5_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-partial-3", "n1", "v4", 9_000),
            vec!["cargo test b".into()],
        )
        .unwrap();
    store.resume_paused_node("n1", Some("c-partial-3"), &authority, 6_000).unwrap();
    assert!(store.selective_redo_for("n1").is_some());
    store.tx_node_event_at("n1", NodeEvent::Cancel, &NodeTransitionContext::default(), 7_000).unwrap();
    assert!(store.selective_redo_for("n1").is_none());
}

#[test]
fn persisted_pending_selective_redos_fail_closed_when_inconsistent() {
    let dir = scratch("human-attention-invalid-redo");
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    crate::orchestration::run::test_add_run(
        &mut store,
        run_for_node("n1", &["cargo test a", "cargo test b"]),
        NodeState::Active,
    );
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope narrowed", 1_000).unwrap();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-redo-load", "n1", "v2", 9_000),
            vec!["cargo test b".into()],
        )
        .unwrap();
    store.resume_paused_node("n1", Some("c-redo-load"), &authority, 2_000).unwrap();
    store.save(&dir).unwrap();

    for mutated in [
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["pending_selective_redos"]["n1"] = serde_json::json!([]);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["pending_selective_redos"]["n1"] = serde_json::json!(["cargo test b", "cargo test b"]);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["pending_selective_redos"]["missing"] = serde_json::json!(["cargo test b"]);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["pending_selective_redos"]["n1"] = serde_json::json!(["outside"]);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["nodes"]["n1"]["state"] = serde_json::json!("cancelled");
            raw
        },
    ] {
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&mutated).unwrap()).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn full_invalidation_creates_replacement_node_and_preserves_cancelled_evidence() {
    let dir = scratch("human-attention-replacement-node");
    let mut store = CoreStore::empty();
    let authority = authority_with_grant("agent-1");
    let run = run_for_node("n1", &["cargo test a", "cargo test b"]);
    crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
    store.apply_requirements_change("n1", &WaitOwner::Human("alice".into()), "scope replaced", 1_000).unwrap();
    let before = store.state().nodes["n1"].clone();
    store
        .record_scope_confirmation_with_invalidations(
            confirmation("c-full-replace", "n1", "v2", 9_000),
            vec!["cargo test a".into(), "cargo test b".into()],
        )
        .unwrap();
    let cancelled = store.resume_paused_node("n1", Some("c-full-replace"), &authority, 2_000).unwrap();
    assert_eq!(cancelled.state, NodeState::Cancelled);
    assert!(store.selective_redo_for("n1").is_none());

    let replacement = store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "n1".into(),
            new_node_uuid: "n2".into(),
            new_title: "replacement task".into(),
            new_summary: "task for new scope v2".into(),
            origin: "requirements_change:c-full-replace".into(),
        })
        .unwrap();
    assert_eq!(replacement.node_uuid, "n2");
    assert_eq!(replacement.state, NodeState::Pending);
    assert_eq!(replacement.node_kind, before.node_kind);
    assert_ne!(replacement.handle, before.handle);
    assert_eq!(store.replacement_node_for("n1").map(|row| row.node_uuid.as_str()), Some("n2"));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Cancelled);
    assert_eq!(store.state().nodes["n1"].title, before.title);
    assert_eq!(store.state().runs.get(&run.run_id), Some(&run));
    assert_eq!(store.pause_records_for("n1").len(), 1);
    assert!(store.release_records_for("n1").iter().any(|record| record.event == ReleaseKind::ScopeConfirmed));

    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.replacement_node_for("n1").map(|row| row.node_uuid.as_str()), Some("n2"));
    assert_eq!(loaded.state().runs.get(&run.run_id), Some(&run));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn replace_cancelled_node_rejects_non_cancelled_duplicate_and_invalid_specs() {
    let mut store = CoreStore::empty();
    store.insert_node(node("active", NodeState::Active)).unwrap();
    store.insert_node(node("cancelled", NodeState::Cancelled)).unwrap();
    let err = store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "active".into(),
            new_node_uuid: "n-new".into(),
            new_title: "replacement".into(),
            new_summary: "summary".into(),
            origin: "test".into(),
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);

    let err = store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "cancelled".into(),
            new_node_uuid: " ".into(),
            new_title: "replacement".into(),
            new_summary: "summary".into(),
            origin: "test".into(),
        })
        .unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert_eq!(store.state().handle_seq.get("node").copied().unwrap_or(0), 0);

    let err = store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "cancelled".into(),
            new_node_uuid: "n-new".into(),
            new_title: "replacement".into(),
            new_summary: "summary".into(),
            origin: " ".into(),
        })
        .unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert_eq!(store.state().handle_seq.get("node").copied().unwrap_or(0), 0);

    store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "cancelled".into(),
            new_node_uuid: "n-new".into(),
            new_title: "replacement".into(),
            new_summary: "summary".into(),
            origin: "test".into(),
        })
        .unwrap();
    let dup = store
        .replace_cancelled_node(ReplacementNodeSpec {
            cancelled_node_uuid: "cancelled".into(),
            new_node_uuid: "n-new-2".into(),
            new_title: "replacement 2".into(),
            new_summary: "summary 2".into(),
            origin: "test".into(),
        })
        .unwrap_err();
    assert_eq!(dup.kind, KIND_INVALID_TRANSITION);
    assert!(!store.state().nodes.contains_key("n-new-2"));
}

#[test]
fn wake_payloads_cover_all_four_classes_and_skip_non_waking_waits() {
    let dir = scratch("human-attention-wake-matrix");
    let mut store = CoreStore::empty();
    let owner = WaitOwner::Human("alice".into());
    let cases = [
        ("n-decision", WaitReason::DecisionPending, WakeEventKind::Decision, "choose_path", "decision"),
        ("n-authority", WaitReason::NeedsAuthority, WakeEventKind::Authority, "approve", "authority"),
        ("n-info", WaitReason::NeedsInfo, WakeEventKind::Info, "supply_info", "info"),
        ("n-signoff", WaitReason::NeedsSignoff, WakeEventKind::Signoff, "grant_signoff", "signoff"),
    ];
    for (idx, (node_uuid, cause, expected_kind, option_id, label)) in cases.iter().enumerate() {
        store.insert_node(node(node_uuid, NodeState::Active)).unwrap();
        let draft = WakeDraft {
            question: format!("Question for {label}?"),
            basis: format!("basis recorded for {label}"),
            options: vec![
                WakeOption {
                    id: (*option_id).into(),
                    label: format!("Accept {label}"),
                    impact: format!("{label} proceeds"),
                },
                WakeOption { id: "cancel".into(), label: "Cancel".into(), impact: format!("{label} stops") },
            ],
            recommendation: format!("pick {option_id}"),
            impact: format!("{label} updates the waiting node"),
        };
        store
            .apply_block(
                node_uuid,
                *cause,
                &owner,
                &format!("wait {label}"),
                "execute",
                Some(draft.clone()),
                1_000 + idx as u64,
            )
            .unwrap();
        let payloads = store.wake_payloads_for(node_uuid);
        assert_eq!(payloads.len(), 1, "{node_uuid}");
        let payload = &payloads[0];
        assert_eq!(payload.kind, *expected_kind);
        assert_eq!(payload.question, draft.question);
        assert_eq!(payload.basis, draft.basis);
        assert_eq!(payload.options, draft.options);
        assert_eq!(payload.recommendation, draft.recommendation);
        assert_eq!(payload.impact, draft.impact);
        assert_eq!(payload.recorded_ms, 1_000 + idx as u64);
    }

    store.insert_node(node("n-tree", NodeState::Active)).unwrap();
    store
        .put_decision_tree(crate::orchestration::decision_tree::DecisionTree {
            tree_id: "wake-tree".into(),
            root_id: "q1".into(),
            max_depth: 2,
            timeout_action: crate::orchestration::decision_tree::LeafAction::Escalate,
            questions: BTreeMap::from([(
                "q1".into(),
                crate::orchestration::decision_tree::QuestionNode {
                    id: "q1".into(),
                    prompt: "Proceed with the plan?".into(),
                    options: BTreeMap::from([(
                        "yes".into(),
                        crate::orchestration::decision_tree::NextTarget::Leaf {
                            action: crate::orchestration::decision_tree::LeafAction::Continue,
                        },
                    )]),
                },
            )]),
        })
        .unwrap();
    store.start_decision("n-tree", "wake-tree", &Principal::Human("alice".into()), 2_000, 30_000).unwrap();
    let tree_wakes = store.wake_payloads_for("n-tree");
    assert_eq!(tree_wakes.len(), 1);
    assert_eq!(tree_wakes[0].kind, WakeEventKind::Decision);
    assert!(!tree_wakes[0].question.trim().is_empty());
    assert!(!tree_wakes[0].basis.trim().is_empty());
    assert!(!tree_wakes[0].options.is_empty());
    assert!(!tree_wakes[0].recommendation.trim().is_empty());
    assert!(!tree_wakes[0].impact.trim().is_empty());

    store.insert_node(node("n-paused", NodeState::Active)).unwrap();
    store.apply_human_pause("n-paused", &owner, "pause without wake", 3_000).unwrap();
    assert!(store.wake_payloads_for("n-paused").is_empty());

    store.insert_node(node("n-orphan", NodeState::Active)).unwrap();
    store
        .apply_block(
            "n-orphan",
            WaitReason::OrphanedObserved,
            &WaitOwner::RecoveryOwner(RecoveryOwner::Parent),
            "parent exited",
            "orphan",
            None,
            4_000,
        )
        .unwrap();
    assert!(store.wake_payloads_for("n-orphan").is_empty());

    store.insert_node(node("n-bad-wake", NodeState::Active)).unwrap();
    for bad in [
        WakeDraft {
            question: "Valid?".into(),
            basis: "basis".into(),
            options: vec![WakeOption { id: "a".into(), label: "A".into(), impact: "i".into() }],
            recommendation: "   ".into(),
            impact: "impact".into(),
        },
        WakeDraft {
            question: "Valid?".into(),
            basis: "basis".into(),
            options: vec![
                WakeOption { id: "dup".into(), label: "A".into(), impact: "i".into() },
                WakeOption { id: "dup".into(), label: "B".into(), impact: "j".into() },
            ],
            recommendation: "pick a".into(),
            impact: "impact".into(),
        },
    ] {
        let err = store
            .apply_block("n-bad-wake", WaitReason::NeedsInfo, &owner, "detail", "execute", Some(bad), 5_000)
            .unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        assert_eq!(store.state().nodes["n-bad-wake"].state, NodeState::Active);
        assert!(store.wake_payloads_for("n-bad-wake").is_empty());
    }

    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.state().wake_payloads.len(), 5);
    for (node_uuid, _, expected_kind, _, _) in cases {
        let payloads = loaded.wake_payloads_for(node_uuid);
        assert_eq!(payloads.len(), 1);
        assert_eq!(payloads[0].kind, expected_kind);
    }
    assert_eq!(loaded.wake_payloads_for("n-tree").len(), 1);
    assert!(loaded.wake_payloads_for("n-paused").is_empty());
    assert!(loaded.wake_payloads_for("n-orphan").is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn signoff_wait_requires_release_record_rejects_rewrites_and_allows_cancel() {
    let mut store = CoreStore::empty();
    let reviewer = WaitOwner::Human("reviewer".into());
    let intruder = WaitOwner::Human("bob".into());
    store.insert_node(node("n-grant", NodeState::Verifying)).unwrap();
    store
        .apply_block("n-grant", WaitReason::NeedsSignoff, &reviewer, "approve delivery", "verify", None, 1_000)
        .unwrap();
    let missing = store
        .tx_node_event(
            "n-grant",
            NodeEvent::SignalReady,
            &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
        )
        .unwrap_err();
    assert_eq!(missing.kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.state().nodes["n-grant"].state, NodeState::Waiting);

    store.record_release_event("n-grant", ReleaseKind::SignoffGranted, &reviewer, 2_000).unwrap();
    let original = store.release_records_for("n-grant");
    assert_eq!(original.len(), 1);
    assert_eq!(original[0].event, ReleaseKind::SignoffGranted);
    assert_eq!(original[0].principal, reviewer);
    assert!(!original[0].wait_id.trim().is_empty());
    assert_eq!(original[0].recorded_ms, 2_000);
    assert_eq!(
        store.record_release_event("n-grant", ReleaseKind::SignoffGranted, &intruder, 3_000).unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(store.release_records_for("n-grant"), original);
    store.record_release_event("n-grant", ReleaseKind::SignoffGranted, &reviewer, 4_000).unwrap();
    assert_eq!(store.release_records_for("n-grant"), original);

    store.insert_node(node("n-reject", NodeState::Verifying)).unwrap();
    store
        .apply_block("n-reject", WaitReason::NeedsSignoff, &reviewer, "reject delivery", "verify", None, 1_000)
        .unwrap();
    store.record_release_event("n-reject", ReleaseKind::SignoffRejected, &reviewer, 2_000).unwrap();
    let rejected = store.release_records_for("n-reject");
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].event, ReleaseKind::SignoffRejected);
    assert_eq!(
        store.record_release_event("n-reject", ReleaseKind::SignoffRejected, &intruder, 3_000).unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(store.release_records_for("n-reject"), rejected);
    store.record_release_event("n-reject", ReleaseKind::SignoffRejected, &reviewer, 4_000).unwrap();
    assert_eq!(store.release_records_for("n-reject"), rejected);

    let verifying = store
        .tx_node_event(
            "n-reject",
            NodeEvent::SignalReady,
            &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(verifying.state, NodeState::Verifying);
    let cancelled = store.tx_node_event("n-reject", NodeEvent::Cancel, &NodeTransitionContext::default()).unwrap();
    assert_eq!(cancelled.state, NodeState::Cancelled);
}
