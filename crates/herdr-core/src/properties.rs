//! Property and regression checks over `core_sm` (`NodeState`, `AgentState`,
//! `GroupState`), `core_store` (`core-state.json`), and orchestration utilities.

use crate::orchestration::core_sm::{
    NodeEvent, NodeState, NodeTransitionContext, NodeWaitInfo, ResumeState, transition_node,
};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::graph::{self, Claim, HeldBy, Leaf, Pattern, Scope};
use crate::orchestration::run::gate::{self, GateInputs};
use crate::orchestration::run::recover::{self, Facts as RecoverFacts, Line};
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict::{self, AcceptanceOutcome};
use crate::orchestration::run::{ReclaimPolicy, sample_record};
use crate::orchestration::types::{ReleaseKind, ReleaseRecord, WaitOwner, WaitReason};
use crate::runtime::TerminalObservation;
use crate::runtime::{Core, holding_state_lock};
use crate::terminals::{NewTerminal, Registry};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-prop-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

#[test]
fn transition_matrix_is_closed_and_refusals_do_not_mutate() {
    let default_ctx = NodeTransitionContext::default();
    let resume_state = |state| match state {
        NodeState::Pending => ResumeState::Pending,
        NodeState::Ready => ResumeState::Ready,
        NodeState::Verifying => ResumeState::Verifying,
        _ => ResumeState::Active,
    };
    for state in NodeState::ALL {
        for event in NodeEvent::ALL {
            let record = sample_record(state);
            let ctx = match (state, event) {
                (NodeState::Ready, NodeEvent::Activate) => NodeTransitionContext {
                    queue_head_matches: true,
                    queue_entry_token_matches: true,
                    agent_ready_or_idle: true,
                    queue_membership_count: 1,
                    ..default_ctx.clone()
                },
                (NodeState::Ready, NodeEvent::ClaimBoardClaim) => {
                    NodeTransitionContext { claim_board_valid: true, ..default_ctx.clone() }
                }
                (NodeState::Ready | NodeState::Active | NodeState::Verifying, NodeEvent::Block) => {
                    NodeTransitionContext {
                        wait_info: Some(NodeWaitInfo {
                            wait_cause: WaitReason::NeedsAuthority,
                            wait_detail: "test".into(),
                            wait_owner: WaitOwner::Human("owner".into()),
                            release_event: "signal_ready".into(),
                            return_point: "decide".into(),
                            resume_state: resume_state(state),
                            needs_you_id: None,
                        }),
                        ..default_ctx.clone()
                    }
                }
                (
                    NodeState::Pending
                    | NodeState::Ready
                    | NodeState::Active
                    | NodeState::Waiting
                    | NodeState::Verifying,
                    NodeEvent::HumanPause | NodeEvent::RequirementsChanged,
                ) => NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_cause: WaitReason::PausedByHuman,
                        wait_detail: "paused".into(),
                        wait_owner: WaitOwner::Human("owner".into()),
                        release_event: "signal_ready".into(),
                        return_point: "pause".into(),
                        resume_state: resume_state(state),
                        needs_you_id: None,
                    }),
                    ..default_ctx.clone()
                },
                (NodeState::Active, NodeEvent::DeterministicCompleted) => {
                    NodeTransitionContext { deterministic_receipt: Some("ok".into()), ..default_ctx.clone() }
                }
                (NodeState::Active, NodeEvent::ExecutorLost) => {
                    NodeTransitionContext { queue_entry_token_matches: true, ..default_ctx.clone() }
                }
                (NodeState::Active, NodeEvent::SettleLive) => {
                    NodeTransitionContext { settle_live_allowed: true, ..default_ctx.clone() }
                }
                (NodeState::Waiting, NodeEvent::SignalReady) => NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_cause: WaitReason::NeedsAuthority,
                        wait_detail: "test".into(),
                        wait_owner: WaitOwner::Human("owner".into()),
                        release_event: "signal_ready".into(),
                        return_point: "test".into(),
                        resume_state: ResumeState::Active,
                        needs_you_id: None,
                    }),
                    release_condition_revalidated: true,
                    release_record_matches: true,
                    ..default_ctx.clone()
                },
                (NodeState::Verifying, NodeEvent::VerificationPassed) => {
                    NodeTransitionContext { actor_agent_uuid: Some("verifier".into()), ..default_ctx.clone() }
                }
                _ => default_ctx.clone(),
            };
            let pure = transition_node(state, event, &ctx);
            let mut store = CoreStore::empty();
            crate::orchestration::run::test_add_run(&mut store, record.clone(), state);
            if state == NodeState::Waiting
                && let Some(wait) = store.state().nodes[&record.node_uuid].wait.as_ref()
            {
                store.push_release_record(
                    &record.node_uuid,
                    ReleaseRecord {
                        event: ReleaseKind::AuthorityConsumed,
                        principal: wait.wait_owner.clone(),
                        wait_id: wait.wait_id(&record.node_uuid),
                        recorded_ms: 1_000,
                    },
                );
            }
            let before = serde_json::to_value(&record).unwrap();
            let observed = Observed { now_ms: 2000, ctx, ..Default::default() };
            let applied = transition::apply(&mut store, &record.run_id, record.attempt, event, &observed);
            assert_eq!(applied.is_ok(), pure.is_ok(), "{state:?} x {event:?}");
            if applied.is_err() {
                assert_eq!(serde_json::to_value(store.get(&record.run_id, record.attempt).unwrap()).unwrap(), before);
            }
        }
    }
}

#[test]
fn gate_is_the_conjunction_of_four_facts_and_never_reclaims_never_runs() {
    for mask in 0..16u8 {
        let inputs = GateInputs {
            acceptance_passed: mask & 1 != 0,
            exit_confirmed: mask & 2 != 0,
            worktree_settled: mask & 4 != 0,
            report_preserved: mask & 8 != 0,
        };
        for policy in [ReclaimPolicy::WhenDone, ReclaimPolicy::Never] {
            let mut record = sample_record(NodeState::Verifying);
            record.reclaim_policy = policy;
            let report = gate::evaluate(&record, inputs);
            assert_eq!(report.blockers.len(), (mask.count_ones() as usize).abs_diff(4));
            assert_eq!(report.reclaimable, mask == 15 && policy == ReclaimPolicy::WhenDone);
            assert_eq!(report.never_excluded, policy == ReclaimPolicy::Never);
        }
    }
}

#[test]
fn a_killed_terminal_without_exit_evidence_can_never_verify() {
    let mut reg = Registry::default();
    let id = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("creates");
    {
        let t = reg.terminals.get_mut(&id).expect("record");
        t.pid = Some(42);
        t.program_started_ms = Some(1500);
    }
    reg.finish(id, None, None, "killed", 2000);
    let terminal = &reg.terminals[&id];
    let observed = TerminalObservation::from_terminal(terminal);
    assert!(!observed.exit_proven);
    let passing = vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }];
    let blocker = verdict::verification_blocker(&observed, &passing).expect("killed cannot verify");
    assert!(blocker.contains("exit_not_proven"), "{blocker}");
    let mut record = sample_record(NodeState::Verifying);
    record.terminal = Some(terminal.address.clone());
    let report = gate::evaluate_facts(&record, terminal, &passing, true);
    assert!(!report.reclaimable);
    assert!(report.blocker_names().contains(&"exit_not_proven"));
}

fn leaf_with(files: &[&str], resources: &[&str]) -> Leaf {
    Leaf {
        id: "id-1".into(),
        position: "1".into(),
        title: "leaf".into(),
        state: "TODO".into(),
        files: files.iter().map(|f| f.to_string()).collect(),
        resources: resources.iter().map(|r| r.to_string()).collect(),
        ..Default::default()
    }
}

#[test]
fn glob_intersection_is_symmetric_and_matches_literal_paths() {
    let atoms = ["a", "b", "*", "?", "**"];
    let mut patterns = Vec::new();
    for one in atoms {
        patterns.push(Pattern::parse(one).expect("valid atom"));
        for two in atoms {
            patterns.push(Pattern::parse(&format!("{one}/{two}")).expect("valid two segments"));
        }
    }
    for p in &patterns {
        assert!(p.intersects(p));
        for q in &patterns {
            assert_eq!(p.intersects(q), q.intersects(p));
        }
    }
    let paths = ["a", "b", "a/a", "a/b", "b/a", "a/b/b", "b/b/a", "ab", "a/a/a/b"];
    for p in &patterns {
        for path in paths {
            let literal = Pattern::parse(path).expect("literal path");
            assert_eq!(p.matches(path), p.intersects(&literal));
        }
    }
}

#[test]
fn claims_fall_closed_to_whole_repository_and_conflicts_are_symmetric() {
    for bad in ["", "/abs.rs", "!keep", "a/../b.rs", "a//b.rs", "a\\b.rs", "C:a", "a\0b.rs"] {
        let claim = Claim::of(&leaf_with(&[bad], &[]));
        assert_eq!(claim.scope, Scope::WholeRepository);
        assert!(claim.patterns.is_empty());
    }
    let holder = || HeldBy::Leaf { leaf: "other".into(), position: "2".into() };
    let a = Claim::of(&leaf_with(&["src/**"], &[]));
    let b = Claim::of(&leaf_with(&["src/a.rs"], &[]));
    assert!(graph::conflict(&a, &b, holder()).is_some());
    assert!(graph::conflict(&b, &a, holder()).is_some());
}

#[test]
fn legacy_runs_json_is_refused_and_never_overwritten() {
    let root = scratch("legacy-refused");
    let state = root.join("state");
    let dir = state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let runs_path = dir.join("runs.json");
    std::fs::write(&runs_path, b"not json").unwrap();
    let mut tables = crate::orchestration::Tables::load(&state).expect("loads fail-closed");
    assert_eq!(
        tables.core_error().map(|e| e.kind.as_str()),
        Some(crate::orchestration::core_store::KIND_LEGACY_FORMAT_REFUSED)
    );
    assert!(tables.save_core_state().is_err(), "legacy state stays refused");
    assert_eq!(std::fs::read(&runs_path).unwrap(), b"not json");
    assert!(!dir.join(crate::orchestration::core_store::CORE_STATE_FILE).exists());
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn rejected_core_state_is_not_overwritten_by_dirty_save() {
    let root = scratch("core-state-rejected");
    let state = root.join("state");
    let dir = state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(crate::orchestration::core_store::CORE_STATE_FILE);
    let original = br#"{"format_version":5,"executions":{"run-keep":{"run_id":"run-keep"}}}"#;
    std::fs::write(&path, original).unwrap();

    let tables = crate::orchestration::Tables::load(&state).expect("loads fail-closed");
    let error = tables.core_error().expect("legacy executions is rejected");
    assert_eq!(error.kind, crate::orchestration::core_store::KIND_FORMAT_VERSION_MISMATCH);
    tables.save_dirty();
    assert_eq!(
        tables.core_error().map(|error| error.kind.as_str()),
        Some(crate::orchestration::core_store::KIND_FORMAT_VERSION_MISMATCH)
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);

    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn missing_core_state_first_start_saves_empty_store() {
    let root = scratch("first-start");
    let state = root.join("state");
    let dir = state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(crate::orchestration::core_store::CORE_STATE_FILE);

    let tables = crate::orchestration::Tables::load(&state).expect("loads");
    assert!(tables.core_error().is_none(), "missing state is a normal empty store");
    tables.save_dirty();
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("saved")).expect("valid json");
    assert_eq!(saved["format_version"], crate::orchestration::core_store::FORMAT_VERSION);
    assert_eq!(saved["nodes"], serde_json::json!({}));
    assert!(saved.get("executions").is_none());
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn valid_core_state_can_save_without_dropping_records() {
    let root = scratch("valid-state");
    let state = root.join("state");
    let dir = state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(crate::orchestration::core_store::CORE_STATE_FILE);
    std::fs::write(
        &path,
        br#"{"format_version":6,"edges":[],"nodes":{"node-keep":{"node_uuid":"node-keep","handle":"node-keep","node_kind":"task","title":"node-keep","summary":"node-keep","revision":0,"state":"ready","attempt":0}}}"#,
    )
    .unwrap();

    let tables = crate::orchestration::Tables::load(&state).expect("loads");
    assert!(tables.core_error().is_none(), "valid state is readable");
    tables.save_dirty();
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).expect("saved")).expect("valid json");
    assert_eq!(saved["nodes"]["node-keep"]["handle"], "node-keep");
    assert!(saved.get("executions").is_none());
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn an_unsettled_machine_line_defers_runs_byte_identically() {
    let terminals = BTreeMap::new();
    let workspaces = crate::orchestration::workspace::Table::default();
    let mut record = sample_record(NodeState::Active);
    record.machine = Some("m1".into());
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut store, record.clone(), NodeState::Active);
    let empty_lines = BTreeMap::new();
    let facts = RecoverFacts { terminals: &terminals, workspaces: &workspaces, lines: &empty_lines, now_ms: 2000 };
    assert_eq!(recover::classify(&store, &record, &facts).0, recover::Class::Deferred);

    let failed_lines = BTreeMap::from([("m1".to_string(), Line::Failed)]);
    let facts = RecoverFacts { terminals: &terminals, workspaces: &workspaces, lines: &failed_lines, now_ms: 2000 };
    assert_eq!(recover::classify(&store, &record, &facts).0, recover::Class::Unknown);
}

#[test]
fn the_state_lock_depth_is_tracked_outside_debug_assertions_too() {
    let root = scratch("lock-depth");
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core =
        Core::start(paths, crate::api::CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    assert!(!holding_state_lock());
    {
        let _st = core.lock();
        assert!(holding_state_lock());
    }
    assert!(!holding_state_lock());
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn reconcile_run_notice_wakes_waiters() {
    let root = scratch("reconcile-notify");
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core =
        Core::start(paths, crate::api::CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    {
        let notified = core.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let mut st = core.lock();
            core.reconcile_runs(&mut st, None);
        }
        assert!(tokio::time::timeout(std::time::Duration::from_millis(100), notified).await.is_ok());
    }
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn an_identical_run_write_keeps_the_single_store_snapshot() {
    let record = sample_record(NodeState::Active);
    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut store, record.clone(), NodeState::Active);
    store.put(record.clone()).expect("identical rewrite");
    let mut changed = record;
    changed.updated_ms += 1;
    let stored = store.put(changed).expect("changed write");
    assert_eq!(stored.updated_ms, 1001);
}

#[test]
fn report_body_cap_and_terminal_projection_stay_clean() {
    let cap = crate::orchestration::report::REPORT_BODY_MAX_BYTES;
    let body = "x".repeat(cap + 128);
    let (kept, truncated) = crate::orchestration::report::cap_body(&body);
    assert!(truncated && kept.len() <= cap);

    let mut reg = Registry::default();
    let id = reg
        .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("creates");
    let wire = serde_json::to_value(crate::terminals::Public(reg.terminals[&id].clone())).unwrap();
    for key in ["rounds", "park_reason", "wait", "claim", "lease_id", "run_id"] {
        assert!(wire.get(key).is_none());
    }
    assert!(json!(wire).is_object());
}
