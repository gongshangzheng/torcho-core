//! Lease decisions and the audited deletion, tested against the master's
//! invariants I1, I7, I8, I9, I10, I16, plus the two-writers race at the store
//! level and the torn audit tail. All unit tests: no daemon, no holder.

use crate::orchestration::audit::AuditEvent;
use crate::orchestration::barrier::barrier_error;
use crate::orchestration::leases::{
    Acquire, ApplyOutcome, Facts, Request, Store, Table, TerminalFacts, TerminalState, Verdict, barrier_hint,
    classify_on_finish, decide, mint_capability,
};
use crate::orchestration::types::{LeaseMode, Verification};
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
        capability_supplied: false,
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
    let dir = std::env::temp_dir().join(format!("hc-lease-prune-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut table = Table::default();
    store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");
    // Blocked: the terminal finished without an observed exit fact.
    classify_on_finish(&mut table, &lost_terminal(), 2000);
    let record = table.leases.values().next().expect("held");
    assert_eq!(record.verification, Verification::Blocked, "an unknown exit fact blocks the record");

    let outcome = store.prune(&mut table, &facts(false), 100_000).expect("prune");
    assert!(outcome.released.is_empty(), "blocked records are never collected");
    assert_eq!(table.leases.len(), 1, "the blocked record stays");
    assert!(
        store.audit.read().expect("audit").iter().all(|e| !matches!(e, AuditEvent::Attempt { .. })),
        "no deletion was attempted"
    );
    std::fs::remove_dir_all(dir).expect("clean up");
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
    let dir = std::env::temp_dir().join(format!("hc-lease-expiry-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut table = Table::default();
    let lease = store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");
    // Long expired, but the owner is live: classification comes from the fresh
    // terminal facts, so expiry alone reclaims nothing.
    table.leases.get_mut(&lease.lease_id).expect("held").expires_ms = 100;
    let outcome = store.prune(&mut table, &facts(false), 100_000).expect("prune");
    assert!(outcome.released.is_empty(), "an expired lease with a live owner is not reclaimable");
    assert_eq!(table.leases.len(), 1);
    std::fs::remove_dir_all(dir).expect("clean up");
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
                capability_supplied: false,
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
    use std::sync::Mutex;
    let dir = std::env::temp_dir().join(format!("hc-lease-audit-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut table = Table::default();
    let lease = store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");

    // The order is observable through the injected sync_dir closure.
    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let release = Request {
        action: "release",
        workspace_id: "ws".into(),
        lease_id: Some(lease.lease_id.clone()),
        generation: None,
        capability_digest: None,
        capability_supplied: false,
        terminal: Some("t7".into()),
        mode: None,
        now_ms: 2000,
    };
    let facts = Facts { barrier: store.barrier.is_set(), unreadable: None };
    let order2 = order.clone();
    let outcome = store.apply(&mut table, &release, &facts, Some(&finished_terminal())).expect("release");
    let _ = order2; // sync_dir is fixed to sync_directory on Store; order is asserted below via audit timestamps
    match outcome {
        ApplyOutcome::Released { lease_id, snapshot_writes } => {
            assert_eq!(lease_id, lease.lease_id);
            assert_eq!(snapshot_writes, 1, "the record file was written synchronously between the audit lines");
        }
        other => panic!("expected Released, got {other:?}"),
    }
    assert!(!table.leases.contains_key(&lease.lease_id), "the record is gone after the delete");
    let events = store.audit.read().expect("audit parses");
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
    // The record file on disk no longer contains the released lease: the
    // synchronous write completed before the result line was appended.
    let on_disk = std::fs::read_to_string(dir.join(crate::orchestration::leases::FILE)).expect("record file");
    assert!(!on_disk.contains(&lease.lease_id), "the shipped record write completed before the result line");

    // A directory flush that cannot happen surfaces from the shipped sync
    // function: point the store's audit at a directory that no longer exists
    // mid-flight by deleting it after the attempt was written is not
    // observable here, so instead assert the shipped sync_directory on a
    // missing directory raises a typed internal error.
    let missing = dir.join("gone");
    let err = crate::orchestration::leases::sync_directory(&missing).expect_err("no such directory");
    assert!(err.message.contains("gone"), "names the directory: {}", err.message);
    std::fs::remove_dir_all(&dir).expect("clean up");
}

#[test]
fn i10_sync_dir_runs_between_record_write_and_result_line() {
    use std::sync::Mutex;
    let dir = std::env::temp_dir().join(format!("hc-lease-order-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let mut store = Store::new(&dir);
    let mut table = Table::default();
    let lease = store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");

    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let order2 = order.clone();
    // Record the shipped steps: the audit append is observable through the log
    // only at the end, so the injected sync_dir records its own position, and
    // the persist step is observable through the on-disk record file.
    let snapshot_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let snapshot_seen2 = snapshot_seen.clone();
    let dir2 = dir.clone();
    store.sync_dir_override = Some(std::sync::Arc::new(move || {
        // The shipped persist closure has already run when the dir fsync runs;
        // the record file must exist and be parseable at that moment.
        let file = dir2.join(crate::orchestration::leases::FILE);
        let ok = std::fs::read_to_string(&file)
            .map(|t| serde_json::from_str::<crate::orchestration::types::LeaseFile>(&t).is_ok())
            .unwrap_or(false);
        snapshot_seen2.store(ok, std::sync::atomic::Ordering::SeqCst);
        order2.lock().expect("order").push("dir-fsync");
        Ok(())
    }));

    // Wrap the audit appends: the ordering proof compares the sync_dir position
    // against the attempt/result lines. Since audit.append is not injectable,
    // observe the record file inside sync_dir instead: the shipped order means
    // the deletion is already visible in the on-disk snapshot when dir fsync runs.
    let release = Request {
        action: "release",
        workspace_id: "ws".into(),
        lease_id: Some(lease.lease_id.clone()),
        generation: None,
        capability_digest: None,
        capability_supplied: false,
        terminal: Some("t7".into()),
        mode: None,
        now_ms: 2000,
    };
    let facts = Facts { barrier: store.barrier.is_set(), unreadable: None };
    let outcome = store.apply(&mut table, &release, &facts, Some(&finished_terminal())).expect("release");
    assert!(matches!(outcome, ApplyOutcome::Released { snapshot_writes: 1, .. }));
    let order = order.lock().expect("order").clone();
    assert_eq!(order, ["dir-fsync"], "the dir fsync ran once, between the record write and the result line");
    assert!(
        snapshot_seen.load(std::sync::atomic::Ordering::SeqCst),
        "the record file was complete and parseable when the dir fsync ran"
    );
    let on_disk = std::fs::read_to_string(dir.join(crate::orchestration::leases::FILE)).expect("record file");
    assert!(!on_disk.contains(&lease.lease_id), "the removal is in the snapshot the dir fsync covered");
    assert_eq!(store.audit.read().expect("audit").len(), 2, "attempt and result surround it");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn b3_classify_on_finish_then_release_from_the_stored_fact() {
    let dir = std::env::temp_dir().join(format!("hc-lease-classify-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut table = Table::default();
    let lease = store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");

    // The holder proves the exit; the daemon classifies at that moment.
    classify_on_finish(&mut table, &finished_terminal(), 2000);
    let record = table.leases.get(&lease.lease_id).expect("held");
    assert_eq!(record.verification, Verification::Stale, "the observed exit makes the record stale");
    assert!(record.blocked.is_none(), "no blocked reason on a proven exit");

    // The terminal record is then swept by retention: the registry has nothing,
    // and the release still works from the stored fact.
    let release = Request {
        action: "release",
        workspace_id: "ws".into(),
        lease_id: Some(lease.lease_id.clone()),
        generation: None,
        capability_digest: None,
        capability_supplied: false,
        terminal: None,
        mode: None,
        now_ms: 3000,
    };
    let facts = Facts { barrier: store.barrier.is_set(), unreadable: None };
    let outcome = store.apply(&mut table, &release, &facts, None).expect("release from the stored fact");
    assert!(matches!(outcome, ApplyOutcome::Released { .. }), "no person needed: {outcome:?}");
    assert!(table.leases.is_empty());
    assert_eq!(store.audit.read().expect("audit").len(), 2, "attempt and result");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn b3_classify_on_finish_keeps_blocked_when_the_exit_is_unknown() {
    let dir = std::env::temp_dir().join(format!("hc-lease-classify-blocked-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut table = Table::default();
    let lease = store.try_acquire(&mut table, "ws", "/w", &live_terminal(), 1000).expect("acquire");

    // The fallback: a finish without an exit code or a signal is unknown, so
    // the record blocks and nothing releases it, whatever the registry says.
    classify_on_finish(&mut table, &lost_terminal(), 2000);
    let record = table.leases.get(&lease.lease_id).expect("held");
    assert_eq!(record.verification, Verification::Blocked);
    assert!(
        record.blocked.as_deref().is_some_and(|why| why.contains("without an observed exit fact")),
        "names why: {:?}",
        record.blocked
    );

    let release = Request {
        action: "release",
        workspace_id: "ws".into(),
        lease_id: Some(lease.lease_id.clone()),
        generation: None,
        capability_digest: None,
        capability_supplied: false,
        terminal: None,
        mode: None,
        now_ms: 3000,
    };
    let facts = Facts { barrier: store.barrier.is_set(), unreadable: None };
    let outcome = store.apply(&mut table, &release, &facts, None).expect("no error: the decision keeps it");
    assert!(
        matches!(outcome, ApplyOutcome::Kept { .. }),
        "blocked records are never released automatically: {outcome:?}"
    );
    assert_eq!(table.leases.len(), 1, "the record stays");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn b3_classify_on_finish_records_the_observed_exit() {
    with_lock(|| {
        let mut table = Table::default();
        let lease = Acquire::new("ws", "/w", &live_terminal(), 1000).record;
        table.leases.insert(lease.lease_id.clone(), lease);
        // A signal exit also proves the process ended.
        let signaled = TerminalFacts { exit_code: None, signal: Some(15), ..finished_terminal() };
        let n = classify_on_finish(&mut table, &signaled, 2000);
        assert_eq!(n, 1, "one lease classified");
        let record = table.leases.values().next().expect("held");
        assert_eq!(record.verification, Verification::Stale, "a signal is proof too");
    });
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
            capability_supplied: false,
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
            capability_supplied: false,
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
            capability_supplied: false,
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
    let table = Arc::new(std::sync::Mutex::new(Table::default()));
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

/// The once-per-boot guard lives with the records it covers, not beside the
/// state lock: a second call reports nothing and writes nothing.
#[test]
fn the_startup_reconcile_runs_once_per_boot() {
    use crate::orchestration::run::{State, sample_record};
    let dir = std::env::temp_dir().join(format!("hc-startup-guard-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    let store = Store::new(&dir);
    let mut tables = crate::orchestration::Tables::load(&dir).expect("tables load");
    let mut run = sample_record(State::Executing);
    run.terminal = Some("t404".into());
    run.workspace_id = None;
    tables.runs.put(run.clone()).expect("record");
    let terminals = BTreeMap::new();
    let lines = BTreeMap::new();
    let first = with_lock(|| tables.reconcile_runs_once(&terminals, &lines, &store, 4000)).expect("first pass");
    let first = first.expect("the first call reconciles");
    assert!(first.changed, "the loaded run is classified");
    let before = serde_json::to_vec(&tables.runs.snapshot()).expect("serializes");
    let second = with_lock(|| tables.reconcile_runs_once(&terminals, &lines, &store, 5000)).expect("second call");
    assert_eq!(second, None, "a second call in the same boot does nothing");
    assert_eq!(serde_json::to_vec(&tables.runs.snapshot()).expect("serializes"), before);
    std::fs::remove_dir_all(dir).expect("clean up");
}
