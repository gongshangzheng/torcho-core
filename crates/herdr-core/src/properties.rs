//! Property and regression checks for the invariants and historical bugs mapped
//! by the item-87 assessment. No external crates: generators are exhaustive or
//! seeded xorshift, and every check runs against the real decision functions.

use crate::orchestration::graph::{self, Claim, HeldBy, Leaf, Pattern, Scope};
use crate::orchestration::leases::{self, Facts as LeaseFacts, Request, TerminalFacts, TerminalState, Verdict};
use crate::orchestration::run::gate::{self, GateInputs};
use crate::orchestration::run::recover::{self, Facts as RecoverFacts, Line};
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict::{self, AcceptanceOutcome, TerminalObservation};
use crate::orchestration::run::{
    Event, ParkCause, ParkKind, ParkReason, ReclaimPolicy, Run, State, Table, sample_record,
};
use crate::orchestration::types::{LeaseMode, LeaseRecord, Verification};
use crate::rpc::RpcError;
use crate::runtime::{Core, holding_state_lock};
use crate::terminals::{NewTerminal, Registry};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::PathBuf;

const STATES: [State; 9] = [
    State::Admitted,
    State::Provisioned,
    State::Executing,
    State::Settled,
    State::Verified,
    State::Reaped,
    State::Terminated,
    State::Blocked,
    State::NeedsAuthority,
];

const EVENTS: [Event; 13] = [
    Event::Delegate,
    Event::Provision,
    Event::Execute,
    Event::Settle,
    Event::Verify,
    Event::Reap,
    Event::Terminate,
    Event::Park,
    Event::Resume,
    Event::DecideAccept,
    Event::DecideRetry,
    Event::DecideAbort,
    Event::Abandon,
];

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-prop-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

fn valid_record(state: State) -> Run {
    let mut record = sample_record(state);
    if state.is_parked() {
        record.parked_from = Some(State::Executing);
        record.park_reason = Some(ParkReason {
            kind: if state == State::Blocked { ParkKind::Blocked } else { ParkKind::NeedsAuthority },
            cause: ParkCause::HolderLost,
            detail: "observed".into(),
            release_condition: "the condition".into(),
        });
    }
    record
}

fn all_observed() -> Observed {
    Observed {
        now_ms: 2000,
        precondition_satisfied: true,
        precondition_name: "ready".into(),
        workspace_created: true,
        terminal_live_with_pid: true,
        program_started: true,
        lease_held_for_run: true,
        exit_observed: true,
        report_recorded: true,
        evidence_recorded: true,
        evidence_commit_matches_head: true,
        closeout_completed: true,
        workspace_kept: true,
        lease_released_or_absent: true,
        report_disposed: true,
        no_live_terminal_bound: true,
        park_kind: Some(ParkKind::Blocked),
        park_cause: Some(ParkCause::HolderLost),
        park_detail: "observed".into(),
        park_release: "the condition".into(),
        decide_reason: "a stated reason".into(),
        decide_basis: "a stated basis".into(),
    }
}

fn none_observed() -> Observed {
    Observed::default()
}

fn step_locked(record: Option<&Run>, event: Event, observed: &Observed) -> Result<transition::EdgeDraft, RpcError> {
    crate::runtime::take_state_lock_depth_for_tests();
    let result = transition::step(record, event, observed);
    crate::runtime::release_state_lock_depth_for_tests();
    result
}

#[test]
fn transition_table_admits_only_its_named_edges_and_never_mutates_on_refusal() {
    let expected: fn(State) -> Vec<Event> = |state| match state {
        State::Admitted => vec![Event::Provision, Event::Park, Event::DecideAbort],
        State::Provisioned => vec![Event::Execute, Event::Park],
        State::Executing => vec![Event::Settle, Event::Park],
        State::Settled => vec![Event::Verify, Event::Park],
        State::Verified => vec![Event::Reap, Event::Park],
        State::Reaped => vec![Event::Terminate, Event::Park],
        State::Terminated => Vec::new(),
        State::Blocked => vec![Event::Resume, Event::DecideAbort],
        State::NeedsAuthority => vec![Event::DecideAccept, Event::DecideRetry, Event::DecideAbort],
    };
    let observed = all_observed();
    for state in STATES {
        let record = valid_record(state);
        let mut admitted = Vec::new();
        for event in EVENTS {
            let result = step_locked(Some(&record), event, &observed);
            if let Ok(draft) = &result {
                admitted.push(event);
                if draft.skip {
                    assert!(event == Event::DecideAbort, "{state:?} {event:?} may not be a skip: {draft:?}");
                    assert!(matches!(draft.to, State::Terminated), "a skip ends in Terminated");
                }
                if event == Event::Park {
                    assert!(draft.to.is_parked(), "Park lands in a parked state");
                }
            }
            let mut table = Table::default();
            table.runs.insert((record.run_id.clone(), record.attempt), record.clone());
            let before = serde_json::to_value(table.snapshot()).expect("serializes");
            let applied = transition::apply(&mut table, &record.run_id, record.attempt, event, &observed);
            assert_eq!(applied.is_ok(), result.is_ok(), "{state:?} {event:?}: apply agrees with step");
            if applied.is_err() {
                assert_eq!(
                    serde_json::to_value(table.snapshot()).expect("serializes"),
                    before,
                    "{state:?} {event:?}: a refusal writes nothing"
                );
            }
        }
        admitted.sort_by_key(|e| format!("{e:?}"));
        let mut wanted = expected(state);
        wanted.sort_by_key(|e| format!("{e:?}"));
        assert_eq!(admitted, wanted, "legal edges from {state:?} with every fact observed");
    }
    assert!(step_locked(Some(&valid_record(State::Terminated)), Event::Park, &observed).is_err());
    for state in STATES {
        for event in EVENTS {
            let record = valid_record(state);
            let result = step_locked(Some(&record), event, &none_observed());
            assert!(result.is_err(), "{state:?} {event:?} without observed facts must refuse");
        }
    }
}

#[test]
fn abort_and_abandon_skip_need_their_named_conditions() {
    let mut observed = all_observed();
    observed.no_live_terminal_bound = false;
    for state in [State::Admitted, State::Blocked] {
        let record = valid_record(state);
        let err = step_locked(Some(&record), Event::DecideAbort, &observed).expect_err("a live terminal refuses abort");
        assert_eq!(err.kind, transition::KIND_PRECONDITION, "{state:?}: {err:?}");
    }
    let mut orphan = valid_record(State::Blocked);
    orphan.park_reason = Some(ParkReason {
        kind: ParkKind::Blocked,
        cause: ParkCause::OrphanedObserved,
        detail: "observed".into(),
        release_condition: "the condition".into(),
    });
    let observed = all_observed();
    let abandon = step_locked(Some(&orphan), Event::Abandon, &observed).expect("an orphaned child abandons");
    assert!(abandon.skip && abandon.to == State::Terminated);
    let err = step_locked(Some(&orphan), Event::DecideAbort, &observed).expect_err("orphans abandon first");
    assert_eq!(err.kind, transition::KIND_ILLEGAL);
    let err = step_locked(Some(&orphan), Event::Resume, &observed).expect_err("orphans never resume");
    assert_eq!(err.kind, transition::KIND_ILLEGAL);
    let mut no_basis = all_observed();
    no_basis.decide_basis = "   ".into();
    let err = step_locked(Some(&valid_record(State::NeedsAuthority)), Event::DecideAbort, &no_basis)
        .expect_err("abort needs a stated basis");
    assert_eq!(err.kind, transition::KIND_PRECONDITION);
    let mut no_reason = all_observed();
    no_reason.decide_reason.clear();
    assert!(step_locked(Some(&valid_record(State::NeedsAuthority)), Event::DecideAccept, &no_reason).is_err());
}

#[test]
fn gate_is_the_conjunction_of_five_facts_and_never_reclaims_never_runs() {
    for mask in 0..32u8 {
        let inputs = GateInputs {
            acceptance_passed: mask & 1 != 0,
            exit_confirmed: mask & 2 != 0,
            worktree_settled: mask & 4 != 0,
            lease_released_or_absent: mask & 8 != 0,
            report_preserved: mask & 16 != 0,
        };
        for policy in [ReclaimPolicy::WhenDone, ReclaimPolicy::Never] {
            let mut record = sample_record(State::Settled);
            record.reclaim_policy = policy;
            let report = gate::evaluate(&record, inputs);
            assert_eq!(report.blockers.len(), (mask.count_ones() as usize).abs_diff(5));
            assert_eq!(report.reclaimable, mask == 31 && policy == ReclaimPolicy::WhenDone, "mask {mask}");
            assert_eq!(report.never_excluded, policy == ReclaimPolicy::Never);
            let names = report.blocker_names();
            let expected: Vec<&str> = [
                (!inputs.acceptance_passed).then_some("evidence_not_recorded"),
                (!inputs.exit_confirmed).then_some("exit_not_proven"),
                (!inputs.worktree_settled).then_some("worktree_not_settled"),
                (!inputs.lease_released_or_absent).then_some("write_lease_not_verified_released"),
                (!inputs.report_preserved).then_some("report_not_disposed"),
            ]
            .into_iter()
            .flatten()
            .collect();
            assert_eq!(names, expected, "mask {mask}");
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
    assert!(!observed.exit_proven, "a kill without a code or signal proves no exit");
    let passing = vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }];
    let blocker = verdict::verification_blocker(&observed, &passing).expect("killed cannot verify");
    assert!(blocker.contains("exit_not_proven"), "{blocker}");
    let mut record = sample_record(State::Settled);
    record.terminal = Some(terminal.address.clone());
    let report = gate::evaluate_facts(&record, terminal, &passing, true, true);
    assert!(!report.reclaimable, "no exit proof, no reclaim");
    assert!(report.blocker_names().contains(&"exit_not_proven"), "{:?}", report.blocker_names());
}

fn lease_record(verification: Verification, mode: LeaseMode) -> LeaseRecord {
    LeaseRecord {
        lease_id: "0123456789abcdef01234567".into(),
        generation: 3,
        capability_digest: "ab".repeat(32),
        workspace_id: "w1".into(),
        path: "/w".into(),
        terminal: "t7".into(),
        pid: 42,
        started_ms: 1000,
        mode,
        created_ms: 1000,
        expires_ms: 2000,
        verification,
        blocked: None,
    }
}

fn live_terminal(address: &str) -> TerminalFacts {
    TerminalFacts {
        address: address.into(),
        state: TerminalState::Live,
        pid: 42,
        started_ms: 1000,
        exit_code: None,
        signal: None,
    }
}

fn finished_terminal(address: &str, code: Option<i32>) -> TerminalFacts {
    TerminalFacts {
        address: address.into(),
        state: TerminalState::Finished,
        pid: 42,
        started_ms: 1000,
        exit_code: code,
        signal: None,
    }
}

fn request(action: &'static str) -> Request {
    Request {
        action,
        workspace_id: "w1".into(),
        lease_id: Some("0123456789abcdef01234567".into()),
        generation: Some(3),
        capability_digest: Some("ab".repeat(32)),
        capability_supplied: false,
        terminal: None,
        mode: None,
        now_ms: 1500,
    }
}

fn decide_locked(
    table: &BTreeMap<String, LeaseRecord>,
    req: &Request,
    facts: &LeaseFacts,
    terminal: Option<&TerminalFacts>,
) -> Result<Verdict, RpcError> {
    crate::runtime::take_state_lock_depth_for_tests();
    let result = leases::decide(table, req, facts, terminal);
    crate::runtime::release_state_lock_depth_for_tests();
    result
}

fn lease_table(lease: LeaseRecord) -> BTreeMap<String, LeaseRecord> {
    BTreeMap::from([(lease.lease_id.clone(), lease)])
}

#[test]
fn lease_decisions_hold_single_writer_prune_expiry_and_barrier_rules() {
    for barrier in [false, true] {
        for unreadable in [None, Some("broken".to_string())] {
            let facts = LeaseFacts { barrier, unreadable: unreadable.clone() };
            let table = lease_table(lease_record(Verification::Active, LeaseMode::Write));
            for action in ["acquire", "heartbeat", "release", "prune", "list"] {
                let req = request(action);
                let result = decide_locked(&table, &req, &facts, Some(&live_terminal("t7")));
                if barrier {
                    assert_eq!(result.expect_err("barrier blocks").kind, leases::KIND_BARRIER);
                } else if unreadable.is_some() {
                    assert_eq!(result.expect_err("unreadable blocks").kind, leases::KIND_UNREADABLE);
                } else {
                    assert!(
                        !matches!(
                            result.as_ref().err().map(|e| e.kind.as_str()),
                            Some(leases::KIND_BARRIER | leases::KIND_UNREADABLE)
                        ),
                        "{action} with a readable table is not blocked"
                    );
                }
            }
        }
    }

    // I-01: a workspace holds at most one non-stale write lease.
    let clean = LeaseFacts::default();
    let mut req = request("acquire");
    req.lease_id = None;
    req.generation = None;
    req.mode = Some(LeaseMode::Write);
    req.capability_digest = None;
    let empty = BTreeMap::new();
    let granted = decide_locked(&empty, &req, &clean, Some(&live_terminal("t7"))).expect("empty grants");
    let Verdict::Grant { record } = granted else { panic!("acquire grants") };
    let serialized = serde_json::to_value(&record).expect("serializes");
    let text = serialized.to_string();
    assert!(!text.contains("capability_token") && !text.contains("lease_token"), "no token in the grant record");
    for verification in [Verification::Active, Verification::Blocked, Verification::Stale] {
        let table = lease_table(lease_record(verification, LeaseMode::Write));
        let result = decide_locked(&table, &req, &clean, Some(&live_terminal("t8")));
        if verification == Verification::Stale {
            assert!(matches!(result, Ok(Verdict::Grant { .. })), "a stale write lease is collectable");
        } else {
            assert_eq!(result.expect_err("single writer").kind, leases::KIND_HELD);
        }
    }
    let read_table = lease_table(lease_record(Verification::Active, LeaseMode::Read));
    assert!(matches!(decide_locked(&read_table, &req, &clean, Some(&live_terminal("t8"))), Ok(Verdict::Grant { .. })));

    // I-02/I-03/I-04: prune only stale; expiry alone is never evidence; live/blocked keep.
    for verification in [Verification::Active, Verification::Stale, Verification::Blocked] {
        let lease = lease_record(verification, LeaseMode::Write);
        let prune = request("prune");
        let result = decide_locked(&lease_table(lease.clone()), &prune, &clean, None).expect("prune decides");
        if verification == Verification::Stale {
            assert!(matches!(result, Verdict::Release { .. }), "stale prunes");
        } else {
            assert!(matches!(result, Verdict::Keep { .. }), "{verification:?} never prunes");
        }
        let release = request("release");
        let verdicts: Vec<String> = [0u64, 1999, 2000, u64::MAX]
            .into_iter()
            .map(|expires| {
                let mut changed = lease.clone();
                changed.expires_ms = expires;
                format!(
                    "{:?}",
                    decide_locked(&lease_table(changed), &release, &clean, Some(&finished_terminal("t7", None)))
                )
            })
            .collect();
        assert!(verdicts.windows(2).all(|w| w[0] == w[1]), "expiry never changes a release verdict: {verdicts:?}");
    }
    let release = request("release");
    let active_live = decide_locked(
        &lease_table(lease_record(Verification::Active, LeaseMode::Write)),
        &release,
        &clean,
        Some(&live_terminal("t7")),
    )
    .expect_err("a live owner is not released automatically");
    assert_eq!(active_live.kind, "discretion_release");
    let blocked_unknown = decide_locked(
        &lease_table(lease_record(Verification::Blocked, LeaseMode::Write)),
        &release,
        &clean,
        Some(&finished_terminal("t7", None)),
    )
    .expect("blocked keeps");
    assert!(matches!(blocked_unknown, Verdict::Keep { .. }));
    let proven = decide_locked(
        &lease_table(lease_record(Verification::Active, LeaseMode::Write)),
        &release,
        &clean,
        Some(&finished_terminal("t7", Some(0))),
    )
    .expect("proven exit releases");
    assert!(matches!(proven, Verdict::Release { .. }));
    let keep_unknown = decide_locked(
        &lease_table(lease_record(Verification::Active, LeaseMode::Write)),
        &release,
        &clean,
        Some(&finished_terminal("t7", None)),
    )
    .expect("unknown exit keeps");
    assert!(matches!(keep_unknown, Verdict::Keep { .. }));
}

#[test]
fn heartbeat_requires_the_current_generation_and_matching_digest() {
    let table = lease_table(lease_record(Verification::Active, LeaseMode::Write));
    let clean = LeaseFacts::default();
    let ok = request("heartbeat");
    assert!(matches!(decide_locked(&table, &ok, &clean, None), Ok(Verdict::Extend { .. })));
    for (generation, digest) in [
        (Some(2), Some("ab".repeat(32))),
        (Some(3), Some("cd".repeat(32))),
        (Some(3), Some("ab".repeat(31))),
        (Some(3), None),
        (None, Some("ab".repeat(32))),
    ] {
        let mut bad = ok.clone();
        bad.generation = generation;
        bad.capability_digest = digest;
        let err = decide_locked(&table, &bad, &clean, None).expect_err("capability refused");
        assert_eq!(err.kind, leases::KIND_FORBIDDEN, "{generation:?}");
    }
    assert!(crate::orchestration::identity::digest_eq("ab", "ab"));
    assert!(!crate::orchestration::identity::digest_eq("ab", "ac"));
    assert!(!crate::orchestration::identity::digest_eq("ab", "abab"));
    assert!(!crate::orchestration::identity::digest_eq("ab", "AB"));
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
        assert!(p.intersects(p), "a pattern intersects its own language: {}", p.text);
    }
    for p in &patterns {
        for q in &patterns {
            assert_eq!(p.intersects(q), q.intersects(p), "{} vs {}", p.text, q.text);
        }
    }
    let paths = ["a", "b", "a/a", "a/b", "b/a", "a/b/b", "b/b/a", "ab", "a/a/a/b"];
    for p in &patterns {
        for path in paths {
            let literal = Pattern::parse(path).expect("literal path");
            assert_eq!(p.matches(path), p.intersects(&literal), "{} vs {path}", p.text);
        }
    }
    for bad in ["", "/a", "!a", "a/./b", "a/../b", "a//b", "a\\b", "C:a", "a\0b"] {
        assert!(Pattern::parse(bad).is_none(), "{bad:?} is not a provable repository pattern");
    }
}

#[test]
fn claims_fall_closed_to_whole_repository_and_conflicts_are_symmetric() {
    for bad in ["", "/abs.rs", "!keep", "a/../b.rs", "a//b.rs", "a\\b.rs", "C:a", "a\0b.rs"] {
        let claim = Claim::of(&leaf_with(&[bad], &[]));
        assert_eq!(claim.scope, Scope::WholeRepository, "{bad:?}");
        assert!(claim.patterns.is_empty(), "{bad:?}");
    }
    assert_eq!(Claim::of(&leaf_with(&[], &[])).scope, Scope::Unscoped, "no declaration claims nothing");
    let mixed = Claim::of(&leaf_with(&["src/**", "../escape"], &[]));
    assert_eq!(mixed.scope, Scope::WholeRepository, "one unprovable pattern falls the whole claim back");
    let good = Claim::of(&leaf_with(&["src/**", "README.md"], &["worktree/a"]));
    assert_eq!(good.scope, Scope::Proven);
    assert_eq!(good.patterns, vec!["src/**".to_string(), "README.md".to_string()]);

    let claims = vec![
        Claim::of(&leaf_with(&["src/**", "docs/*.md"], &[])),
        Claim::of(&leaf_with(&["src/a.rs"], &[])),
        Claim::of(&leaf_with(&["tests/*"], &[])),
        Claim::of(&leaf_with(&["src/**"], &["gpu"])),
        Claim::of(&leaf_with(&["other/**"], &["gpu"])),
        Claim::of(&leaf_with(&["a/b/c"], &["worktree/x"])),
        Claim::of(&leaf_with(&[], &[])),
        Claim::of(&leaf_with(&["../escape"], &[])),
    ];
    let holder = || HeldBy::Leaf { leaf: "other".into(), position: "2".into() };
    for one in &claims {
        for other in &claims {
            assert_eq!(
                graph::conflict(one, other, holder()).is_some(),
                graph::conflict(other, one, holder()).is_some(),
                "{} vs {}",
                one.leaf,
                other.leaf
            );
        }
    }
    assert!(graph::conflict(&claims[0], &claims[1], holder()).is_some(), "src/** hits src/a.rs");
    assert!(graph::conflict(&claims[2], &claims[1], holder()).is_none(), "disjoint domains do not conflict");
    assert!(graph::conflict(&claims[3], &claims[4], holder()).is_some(), "shared resource token conflicts");
    assert!(graph::conflict(&claims[6], &claims[2], holder()).is_none(), "no declaration hits nothing");
    assert!(graph::conflict(&claims[7], &claims[2], holder()).is_some(), "unprovable scope hits anything");
}

#[test]
fn report_body_cap_keeps_a_utf8_suffix_and_is_idempotent() {
    let cap = crate::orchestration::report::REPORT_BODY_MAX_BYTES;
    let alphabet = ['a', 'é', '中', '\u{1F600}', '\n'];
    let mut state = 0x9E3779B97F4A7C15u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut lengths = vec![0, 1, 2, cap - 2, cap - 1, cap, cap + 1, cap + 2, cap + 3, cap + 300, cap * 2];
    for _ in 0..8 {
        lengths.push((next() as usize) % (cap + 2048));
    }
    for length in lengths {
        let mut body = String::with_capacity(length + 4);
        while body.len() < length {
            body.push(alphabet[(next() as usize) % alphabet.len()]);
        }
        let (kept, truncated) = crate::orchestration::report::cap_body(&body);
        assert_eq!(truncated, body.len() > cap, "length {length}");
        assert!(kept.len() <= cap, "kept {} > cap {cap}", kept.len());
        assert!(body.ends_with(&kept), "the kept tail is a suffix of the body");
        if truncated {
            assert!(!kept.is_empty(), "a truncated body keeps some tail");
        } else {
            assert_eq!(kept, body);
        }
        let (again, retruncated) = crate::orchestration::report::cap_body(&kept);
        assert_eq!(again, kept);
        assert!(!retruncated, "capping is idempotent");
    }
}

#[test]
fn put_handles_are_bounded_hex_and_sweep_removes_only_old_parts() {
    for len in 15..=65usize {
        let handle = "a".repeat(len);
        assert_eq!(crate::put::valid_handle(&handle), (16..=64).contains(&len), "length {len}");
    }
    assert!(!crate::put::valid_handle(&format!("{}g", "a".repeat(15))));
    let root = scratch("put");
    let state = root.join("state");
    let terminal_dir = state.join("files/t1");
    std::fs::create_dir_all(&terminal_dir).unwrap();
    std::fs::create_dir_all(state.join("files/not-a-terminal")).unwrap();
    let stale = terminal_dir.join(format!(".hc-put-{}", "ab".repeat(32)));
    let short = terminal_dir.join(".hc-put-short");
    let nonhex = terminal_dir.join(format!(".hc-put-{}", "z".repeat(32)));
    let staged = terminal_dir.join("report.txt");
    let foreign = state.join("files/not-a-terminal").join(format!(".hc-put-{}", "cd".repeat(32)));
    for path in [&stale, &short, &nonhex, &staged, &foreign] {
        std::fs::write(path, b"x").unwrap();
    }
    crate::put::sweep(&state);
    assert!(!stale.exists(), "a real old part is swept");
    for kept in [&short, &nonhex, &staged, &foreign] {
        assert!(kept.exists(), "{} is not a real part and stays", kept.display());
    }
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn terminal_timestamps_and_orchestration_documents_never_leak_into_terminal_records() {
    let mut reg = Registry::default();
    let id = reg
        .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("creates");
    {
        let t = reg.terminals.get_mut(&id).unwrap();
        t.status = Some(crate::status::Status {
            state: "working".into(),
            kind: None,
            progress: Some(5),
            app: "app".into(),
            title: "t".into(),
            msg: "m".into(),
        });
        t.status_ms = Some(4242);
    }
    let stored = serde_json::to_vec(&reg.terminals[&id]).expect("serializes");
    let back: crate::terminals::Terminal = serde_json::from_slice(&stored).expect("parses");
    assert_eq!(back.status_ms, Some(4242), "the status timestamp survives a round trip");
    assert_eq!(back.status.as_ref().map(|s| s.state.as_str()), Some("working"));
    let wire = serde_json::to_value(crate::terminals::Public(reg.terminals[&id].clone())).unwrap();
    for key in ["rounds", "park_reason", "claim", "lease_id", "run_id"] {
        assert!(wire.get(key).is_none(), "terminal wire record carries no {key}");
    }
}

#[test]
fn an_unreadable_orchestration_table_is_never_overwritten_by_save_dirty() {
    let root = scratch("unreadable");
    let state = root.join("state");
    let dir = state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&dir).unwrap();
    let runs_path = dir.join(crate::orchestration::run::FILE);
    std::fs::write(&runs_path, b"not json").unwrap();
    let tables = crate::orchestration::Tables::load(&state).expect("loads");
    assert!(tables.unreadable_tables().iter().any(|why| why.contains("runs.json")));
    tables.runs.mark_dirty();
    tables.save_dirty();
    for writer in tables.writers() {
        writer.flush_blocking().expect("flushes clean writers");
    }
    assert_eq!(std::fs::read(&runs_path).unwrap(), b"not json", "the unreadable table is left byte-identical");
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(unix)]
#[test]
fn identical_run_content_is_not_rewritten_on_save() {
    use std::os::unix::fs::MetadataExt;
    let root = scratch("run-identical");
    let state = root.join("state");
    let mut tables = crate::orchestration::Tables::load(&state).expect("loads");
    tables.runs.put(sample_record(State::Admitted)).expect("record");
    tables.save_dirty();
    for writer in tables.writers() {
        writer.flush_blocking().expect("writers flush");
    }
    let path = state.join(crate::orchestration::DIR).join(crate::orchestration::run::FILE);
    let inode = std::fs::metadata(&path).expect("runs file").ino();
    tables.runs.mark_dirty();
    tables.save_dirty();
    for writer in tables.writers() {
        writer.flush_blocking().expect("writers flush");
    }
    assert_eq!(
        std::fs::metadata(&path).expect("runs file").ino(),
        inode,
        "identical run content keeps the file in place"
    );
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn an_unsettled_machine_line_defers_runs_byte_identically() {
    let terminals = BTreeMap::new();
    let workspaces = crate::orchestration::workspace::Table::default();
    let mut record = sample_record(State::Executing);
    record.machine = Some("m1".into());
    let mut table = Table::default();
    table.runs.insert((record.run_id.clone(), record.attempt), record.clone());
    let before = serde_json::to_vec(&table.snapshot()).expect("serializes");
    let empty_lines = BTreeMap::new();
    let facts = RecoverFacts { terminals: &terminals, workspaces: &workspaces, lines: &empty_lines, now_ms: 2000 };
    let leases = crate::orchestration::leases::Table::default();
    let (class, detail) = recover::classify(&record, &facts, &leases);
    assert_eq!(class, recover::Class::Deferred, "{detail}");
    assert_eq!(serde_json::to_vec(&table.snapshot()).expect("serializes"), before);

    let failed_lines = BTreeMap::from([("m1".to_string(), Line::Failed)]);
    let facts = RecoverFacts { terminals: &terminals, workspaces: &workspaces, lines: &failed_lines, now_ms: 2000 };
    let (class, detail) = recover::classify(&record, &facts, &leases);
    assert_eq!(class, recover::Class::Unknown, "a failed line classifies unknown: {detail}");
    let rows = serde_json::to_value(table.snapshot()).expect("serializes");
    assert_eq!(rows["runs"][0]["state"], json!("executing"));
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
    assert!(!holding_state_lock(), "no lock held before lock()");
    {
        let _st = core.lock();
        assert!(holding_state_lock(), "the guard marks the lock held");
    }
    assert!(!holding_state_lock(), "dropping the guard clears the mark");
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn document_only_snapshot_omits_terminals_and_keeps_full_subscribers() {
    let root = scratch("snapshot-projection");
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
        let mut st = core.lock();
        st.reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1)
            .expect("terminal creates");
        let docs_only = crate::events::Filter { docs: vec!["torcho.board".into()], ..Default::default() };
        let snapshot = core.snapshot(&st, &docs_only);
        assert_eq!(snapshot["terminals"], json!([]), "a document-only snapshot carries no terminal record");
        let full = core.snapshot(&st, &crate::events::Filter::default());
        assert_eq!(full["terminals"].as_array().map(Vec::len), Some(1), "an unfiltered snapshot carries it");
    }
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
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), notified).await.is_ok(),
            "reconcile wakes run.wait after saving state"
        );
    }
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn equivalent_repository_paths_match_and_escapes_refuse() {
    use crate::orchestration::workspace::{Table as WorkspaceTable, validate_root_containment, workspace_path};
    let root = scratch("canonical-path");
    let real = root.join("real");
    std::fs::create_dir_all(&real).expect("real dir");
    let configured = root.join("worktrees");
    std::fs::create_dir_all(&configured).expect("configured dir");
    #[cfg(unix)]
    let alias = {
        let alias = root.join("alias");
        std::os::unix::fs::symlink(&real, &alias).expect("alias");
        alias
    };
    #[cfg(not(unix))]
    let alias = real.clone();
    let mut table = WorkspaceTable::default();
    let record = table.register_repository_with_common_dir(&alias, 1).expect("registers");
    assert_eq!(table.repo_by_common_dir(&real).expect("canonical spelling matches").repo_id, record.repo_id);
    assert!(validate_root_containment(&configured, &configured.join("inside")).is_ok());
    assert_eq!(
        validate_root_containment(&configured, &root.join("outside")).expect_err("outside refuses").kind,
        crate::orchestration::workspace::KIND_NAME
    );
    assert_eq!(
        validate_root_containment(&configured, &configured.join("..").join("outside"))
            .expect_err("parent segment refuses")
            .kind,
        crate::orchestration::workspace::KIND_NAME
    );
    assert!(workspace_path(&configured, "repo", "slot").is_ok());
    assert!(workspace_path(&configured, "..", "slot").is_err());
    assert!(workspace_path(&configured, "repo", "../slot").is_err());
    assert!(workspace_path(&configured, "repo\0", "slot").is_err(), "NUL in the repository slot is refused");
    assert!(workspace_path(&configured, "repo", "slot\0").is_err(), "NUL in the workspace name is refused");
    let nul_root = PathBuf::from(format!("{}\0", configured.display()));
    assert!(workspace_path(&nul_root, "repo", "slot").is_err(), "NUL in the configured root is refused");
    let nul_requested = configured.join("in\0side");
    assert_eq!(
        validate_root_containment(&configured, &nul_requested).expect_err("NUL path refuses").kind,
        crate::orchestration::workspace::KIND_NAME
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn an_identical_run_write_does_not_dirty_the_table() {
    let record = sample_record(State::Executing);
    let mut table = Table::default();
    table.put(record.clone()).expect("first write");
    assert!(table.take_dirty(), "a new record dirties the table");
    table.put(record.clone()).expect("identical rewrite");
    assert!(!table.take_dirty(), "a byte-identical record queues no new snapshot");
    let mut changed = record;
    changed.updated_ms += 1;
    table.put(changed).expect("changed write");
    assert!(table.take_dirty(), "a changed record dirties the table");
}
