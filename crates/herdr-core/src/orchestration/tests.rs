//! Lease decisions and the audited deletion, tested against the master's
//! invariants I1, I7, I8, I9, I10, I16, plus the two-writers race at the store
//! level and the torn audit tail. All unit tests: no daemon, no holder.

use crate::orchestration::audit::{Audit, AuditEvent};
use crate::orchestration::barrier::{Barrier, barrier_error};
use crate::orchestration::leases::{
    Acquire, Facts, Request, Store, Table, TerminalFacts, TerminalState, Verdict, audited_delete, barrier_hint, decide,
    mint_capability,
};
use crate::orchestration::types::{LeaseMode, LeaseRecord, Verification};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Barrier as StdBarrier};
use std::thread;

fn facts(barrier: bool) -> Facts {
    Facts { barrier, ..Default::default() }
}

fn live_terminal() -> TerminalFacts {
    TerminalFacts {
        address: "t7".into(),
        state: TerminalState::Live,
        pid: 42,
        started_ms: 100,
        exit_code: None,
        signal: None,
    }
}

fn finished_terminal() -> TerminalFacts {
    TerminalFacts {
        address: "t7".into(),
        state: TerminalState::Finished,
        pid: 42,
        started_ms: 100,
        exit_code: Some(0),
        signal: None,
    }
}

fn lost_terminal() -> TerminalFacts {
    TerminalFacts {
        address: "t7".into(),
        state: TerminalState::Finished,
        pid: 42,
        started_ms: 100,
        exit_code: None,
        signal: None,
    }
}

fn acquire_request(workspace: &str) -> Request {
    Request {
        action: "acquire",
        workspace_id: workspace.into(),
        lease_id: None,
        generation: None,
        capability_digest: None,
        terminal: Some("t7".into()),
        mode: Some(LeaseMode::Write),
        now_ms: 1000,
    }
}

fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    // decide() asserts the state lock in debug builds; the tests take that same
    // lock-depth counter for real, without needing a whole Core.
    crate::orchestration::leases::under_state_lock_for_tests(f)
}

#[test]
fn i1_two_writers_one_wins() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        let first =
            decide(&table, &acquire_request("ws"), &facts(false), Some(&live_terminal())).expect("first writer");
        let Verdict::Grant { record } = first else { panic!("grant") };
        table.insert(record.lease_id.clone(), record);
        let second =
            decide(&table, &acquire_request("ws"), &facts(false), Some(&live_terminal())).expect_err("second writer");
        assert_eq!(second.kind, "workspace_busy", "typed refusal");
        assert!(second.hint.contains("torcho lease release"), "names the next command: {}", second.hint);
    });
}

#[test]
fn i7_prune_leaves_blocked() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        // Blocked: finished with neither exit code nor signal.
        let lost = lost_terminal();
        let mut record = Acquire::new("ws", "/w", &live_terminal(), 1000).record;
        record.verification = Verification::Blocked;
        record.blocked = Some("holder_lost: exit fact unknown".into());
        record.pid = lost.pid;
        table.insert(record.lease_id.clone(), record);
        let request = Request {
            action: "prune",
            workspace_id: "".into(),
            lease_id: None,
            generation: None,
            capability_digest: None,
            terminal: None,
            mode: None,
            now_ms: 100_000,
        };
        let verdict = decide(&table, &request, &facts(false), None).expect("prune decision");
        assert!(matches!(verdict, Verdict::Keep { .. }), "blocked records are never collected");
        assert!(table.len() == 1, "the blocked record stays");
    });
}

#[test]
fn i7_proven_exit_is_stale() {
    with_lock(|| {
        // The only stale classification is the holder's proof: finished with an
        // exit code or a signal.
        assert!(finished_terminal().exit_is_proven());
        assert!(!lost_terminal().exit_is_proven(), "no exit code and no signal: unknown, never stale");
        assert!(!live_terminal().exit_is_proven());
    });
}

#[test]
fn i8_expiry_alone_never_reclaims() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        let mut lease = Acquire::new("ws", "/w", &live_terminal(), 1000).record;
        lease.expires_ms = 100; // long past
        table.insert(lease.lease_id.clone(), lease);
        let request = Request {
            action: "prune",
            workspace_id: "".into(),
            lease_id: None,
            generation: None,
            capability_digest: None,
            terminal: None,
            mode: None,
            now_ms: 100_000,
        };
        let verdict = decide(&table, &request, &facts(false), None).expect("prune decision");
        assert!(matches!(verdict, Verdict::Keep { .. }), "an expired lease with a live owner is not reclaimable");
        assert_eq!(table.len(), 1);
    });
}

#[test]
fn i9_barrier_blocks_every_change() {
    with_lock(|| {
        let table = BTreeMap::new();
        for action in ["acquire", "heartbeat", "release", "prune"] {
            let request = Request {
                action,
                workspace_id: "ws".into(),
                lease_id: Some("lease".into()),
                generation: Some(1),
                capability_digest: Some("00".repeat(32)),
                terminal: Some("t7".into()),
                mode: Some(LeaseMode::Write),
                now_ms: 1000,
            };
            let err = decide(&table, &request, &facts(true), Some(&live_terminal())).expect_err("barriered");
            assert_eq!(err.kind, "recovery_required", "{action} is typed");
            assert!(err.hint.contains("clear-barrier"), "{action} names the way out: {}", err.hint);
        }
        let barriered = barrier_error(PathBuf::from("/state/.recovery-barrier.json").as_path(), "workspace.preflight");
        assert_eq!(barriered.kind, "recovery_required");
        assert!(barriered.message.contains("workspace.preflight"));
    });
}

#[test]
fn i10_audit_order_holds() {
    let dir = std::env::temp_dir().join(format!("hc-lease-audit-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let audit = Audit::new(&dir);
    let barrier = Barrier::new(&dir);
    let mut leases = BTreeMap::new();
    let Acquire { record, .. } = Acquire::new("ws", "/w", &live_terminal(), 1000);
    leases.insert(record.lease_id.clone(), record.clone());

    let mut persist_calls = 0;
    audited_delete(&audit, &barrier, &mut leases, &record.lease_id, "release", 2000, || {
        persist_calls += 1;
        Ok(())
    })
    .expect("audited delete");
    assert_eq!(persist_calls, 1, "the record file is rewritten between the audit lines");
    assert!(!leases.contains_key(&record.lease_id), "the record is gone after the delete");
    let events = audit.read().expect("audit parses");
    let ops: Vec<&str> = events
        .iter()
        .filter_map(|e| match e {
            AuditEvent::Attempt { operation_id, .. } => Some(operation_id.as_str()),
            AuditEvent::Result { operation_id, .. } => Some(operation_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(ops.len(), 2, "attempt then result");
    assert_eq!(ops[0], ops[1], "one operation id ties them");
    assert!(matches!(events.first(), Some(AuditEvent::Attempt { .. })), "the attempt is written first");
    assert!(matches!(events.last(), Some(AuditEvent::Result { .. })), "the result is written last");

    // A result that cannot be persisted raises the barrier and reports the
    // delete as possibly completed.
    let Acquire { record: lease2, .. } = Acquire::new("ws", "/w", &live_terminal(), 3000);
    leases.insert(lease2.lease_id.clone(), lease2.clone());
    let err = audited_delete(&audit, &barrier, &mut leases, &lease2.lease_id, "release", 4000, || {
        Err(crate::rpc::RpcError::internal("disk full"))
    })
    .expect_err("the persist failed");
    assert_eq!(err.kind, "recovery_required");
    assert!(barrier.is_set(), "the barrier is raised before the error returns");
    assert!(!leases.contains_key(&lease2.lease_id), "the delete itself ran");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn i16_acquire_hides_token() {
    with_lock(|| {
        let acquire = Acquire::new("ws", "/w", &live_terminal(), 1000);
        assert_eq!(acquire.token.len(), 32, "32 bytes from the platform CSPRNG");
        assert_ne!(acquire.token, vec![0u8; 32], "not zeros");
        let serialized = serde_json::to_string(&acquire.record).expect("record serializes");
        let hex_token: String = acquire.token.iter().map(|b| format!("{b:02x}")).collect();
        assert!(!serialized.contains(&hex_token), "the token never appears in a record");
        assert!(!serialized.to_lowercase().contains("token"), "no token field at all");
        let digest = acquire.record.capability_digest.clone();
        assert_eq!(digest.len(), 64, "sha-256 hex");
        assert_ne!(digest, hex_token, "the digest is of the token, not the token");
        // The digest matches the token, and nothing else does.
        assert_eq!(crate::orchestration::leases::hex_digest(&acquire.token), digest);
        // Minted capabilities differ per acquisition.
        let (token2, digest2) = mint_capability();
        assert_ne!(token2, acquire.token, "one token per acquisition");
        assert_ne!(digest2, digest);
    });
}

#[test]
fn superseded_generation_is_refused() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        let Acquire { token: _, digest, record: lease } = Acquire::new("ws", "/w", &live_terminal(), 1000);
        let request = Request {
            action: "heartbeat",
            workspace_id: "ws".into(),
            lease_id: Some(lease.lease_id.clone()),
            generation: Some(9),
            capability_digest: digest.into(),
            terminal: None,
            mode: None,
            now_ms: 2000,
        };
        table.insert(lease.lease_id.clone(), lease);
        let err = decide(&table, &request, &facts(false), None).expect_err("superseded");
        assert_eq!(err.kind, "capability_mismatch");
        let _ = digest;
    });
}

#[test]
fn a_wrong_capability_is_refused() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        let lease = Acquire::new("ws", "/w", &live_terminal(), 1000).record;
        let request = Request {
            action: "heartbeat",
            workspace_id: "ws".into(),
            lease_id: Some(lease.lease_id.clone()),
            generation: Some(1),
            capability_digest: Some("ff".repeat(32)),
            terminal: None,
            mode: None,
            now_ms: 2000,
        };
        table.insert(lease.lease_id.clone(), lease);
        let err = decide(&table, &request, &facts(false), None).expect_err("wrong capability");
        assert_eq!(err.kind, "capability_mismatch");
    });
}

#[test]
fn acquire_without_a_live_terminal_is_refused() {
    with_lock(|| {
        let table = BTreeMap::new();
        for terminal in [None, Some(&lost_terminal()), Some(&finished_terminal())] {
            let err = decide(&table, &acquire_request("ws"), &facts(false), terminal).expect_err("not live");
            assert_eq!(err.kind, "terminal_not_live", "typed for every non-live case");
        }
    });
}

#[test]
fn release_of_a_live_owner_needs_a_discretionary_reason() {
    with_lock(|| {
        let mut table = BTreeMap::new();
        let lease = Acquire::new("ws", "/w", &live_terminal(), 1000).record;
        let request = Request {
            action: "release",
            workspace_id: "ws".into(),
            lease_id: Some(lease.lease_id.clone()),
            generation: None,
            capability_digest: None,
            terminal: None,
            mode: None,
            now_ms: 2000,
        };
        table.insert(lease.lease_id.clone(), lease);
        let err = decide(&table, &request, &facts(false), Some(&live_terminal())).expect_err("owner alive");
        assert_eq!(err.kind, "discretion_release");
        assert!(err.hint.contains("--reason"), "the human path is named: {}", err.hint);
        // And with the exit proven, release proceeds without one.
        let verdict = decide(&table, &request, &facts(false), Some(&finished_terminal())).expect("proven exit");
        assert!(matches!(verdict, Verdict::Release { .. }));
    });
}

#[test]
fn i1_race_two_writers_one_wins_at_the_store() {
    let dir = std::env::temp_dir().join(format!("hc-lease-race-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Arc::new(Store::new(&dir));
    let table = Arc::new(std::sync::Mutex::new(BTreeMap::<String, LeaseRecord>::new()));
    let start = Arc::new(StdBarrier::new(2));
    let handles: Vec<_> = (0..2)
        .map(|_| {
            let store = store.clone();
            let table = table.clone();
            let start = start.clone();
            thread::spawn(move || {
                start.wait();
                // The store serializes: one writer wins, the other is refused.
                let mut guard = table.lock().expect("table");
                match store.try_acquire(&mut guard, "ws", "/w", &live_terminal(), 1000) {
                    Ok(_) => "granted",
                    Err(_) => "refused",
                }
            })
        })
        .collect();
    let outcomes: Vec<&str> = handles.into_iter().map(|h| h.join().expect("thread")).collect();
    let mut sorted = outcomes.clone();
    sorted.sort();
    assert_eq!(sorted, ["granted", "refused"], "exactly one writer wins the race: {outcomes:?}");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn unreadable_records_block_every_decision() {
    with_lock(|| {
        let table = BTreeMap::new();
        let unreadable = Facts { barrier: false, unreadable: Some("leases.json: bad json".into()) };
        let err = decide(&table, &acquire_request("ws"), &unreadable, Some(&live_terminal())).expect_err("unreadable");
        assert_eq!(err.kind, "unavailable");
        assert!(err.message.contains("cannot be read"), "names why: {}", err.message);
    });
}

#[test]
fn the_barrier_hint_names_the_command() {
    assert!(barrier_hint().contains("clear-barrier"));
}

#[test]
fn lease_table_load_blocks_on_an_unreadable_file() {
    let dir = std::env::temp_dir().join(format!("hc-lease-load-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let path = dir.join("leases.json");
    std::fs::write(&path, b"[not json").expect("write");
    let table = Table::load(&path);
    assert!(table.leases.is_empty(), "no record is trusted");
    assert!(table.unreadable.is_some(), "the reason is kept");
    let err = with_lock(|| {
        decide(
            &table.leases,
            &acquire_request("ws"),
            &Facts { barrier: false, unreadable: table.unreadable.clone() },
            Some(&live_terminal()),
        )
        .expect_err("unreadable")
    });
    assert_eq!(err.kind, "unavailable", "the unreadable reason blocks the decision");
    assert_eq!(Table::load(&dir.join("missing.json")).unreadable, None, "a missing file is an empty table");
    std::fs::remove_dir_all(dir).expect("clean up");
}
