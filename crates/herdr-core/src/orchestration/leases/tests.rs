use super::*;
use crate::orchestration::types::Verification;

fn live() -> TerminalFacts {
    TerminalFacts {
        address: "t7".into(),
        state: TerminalState::Live,
        pid: 42,
        started_ms: 100,
        exit_code: None,
        signal: None,
    }
}

fn finished() -> TerminalFacts {
    TerminalFacts {
        address: "t7".into(),
        state: TerminalState::Finished,
        pid: 42,
        started_ms: 100,
        exit_code: Some(0),
        signal: None,
    }
}

fn supplied_request(mode: LeaseMode, digest: Option<String>) -> Request {
    Request {
        action: "acquire",
        workspace_id: "ws".into(),
        lease_id: None,
        generation: None,
        capability_supplied: digest.is_some(),
        capability_digest: digest,
        terminal: Some("t7".into()),
        mode: Some(mode),
        now_ms: 1000,
    }
}

fn scratch() -> (Store, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("hc-supplied-digest-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    (Store::new(&dir), dir)
}

#[test]
fn a_malformed_supplied_digest_is_refused() {
    let (store, dir) = scratch();
    let mut table = Table::default();
    let facts = Facts { barrier: false, unreadable: None };
    for bad in ["xyz".to_string(), "AB".repeat(32), "a".repeat(63), "a".repeat(65)] {
        let request = supplied_request(LeaseMode::Write, Some(bad.clone()));
        let err = under_state_lock_for_tests(|| store.apply(&mut table, &request, &facts, Some(&live())))
            .expect_err("malformed digest refused");
        assert_eq!(err.kind, KIND_DIGEST_INVALID, "{bad}");
        assert!(err.hint.contains("torcho delegate"), "names the next command: {}", err.hint);
    }
    assert!(table.leases.is_empty(), "nothing stored");
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_duplicate_supplied_digest_is_refused() {
    let (store, dir) = scratch();
    let mut table = Table::default();
    let facts = Facts { barrier: false, unreadable: None };
    let digest = "cd".repeat(32);
    let first = supplied_request(LeaseMode::Write, Some(digest.clone()));
    under_state_lock_for_tests(|| store.apply(&mut table, &first, &facts, Some(&live()))).expect("first grant");
    let mut second = supplied_request(LeaseMode::Write, Some(digest));
    second.workspace_id = "ws2".into();
    let err = under_state_lock_for_tests(|| store.apply(&mut table, &second, &facts, Some(&live())))
        .expect_err("duplicate refused");
    assert_eq!(err.kind, KIND_DIGEST_TAKEN);
    assert_eq!(table.leases.len(), 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_read_lease_with_a_supplied_digest_is_refused() {
    let (store, dir) = scratch();
    let mut table = Table::default();
    let facts = Facts { barrier: false, unreadable: None };
    let request = supplied_request(LeaseMode::Read, Some("ab".repeat(32)));
    let err = under_state_lock_for_tests(|| store.apply(&mut table, &request, &facts, Some(&live())))
        .expect_err("read lease with digest refused");
    assert_eq!(err.kind, KIND_DIGEST_INVALID);
    assert!(table.leases.is_empty());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_happy_path_stores_exactly_the_supplied_digest_with_an_empty_token() {
    let (store, dir) = scratch();
    let mut table = Table::default();
    let facts = Facts { barrier: false, unreadable: None };
    let digest = "ef".repeat(32);
    let request = supplied_request(LeaseMode::Write, Some(digest.clone()));
    let outcome =
        under_state_lock_for_tests(|| store.apply(&mut table, &request, &facts, Some(&live()))).expect("grant");
    let ApplyOutcome::Granted { lease, token } = outcome else { panic!("granted") };
    assert_eq!(lease.capability_digest, digest, "exactly the supplied digest");
    assert!(token.is_empty(), "the caller already holds the token; nothing returned");
    assert_eq!(lease.verification, Verification::Active);
    assert_eq!(lease.generation, 1);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn generations_increment_monotonically_across_releases() {
    let (store, dir) = scratch();
    let writer = crate::orchestration::persistence::Writer::new(dir.join(FILE)).expect("writer");
    let mut table = Table::default();
    let first =
        under_state_lock_for_tests(|| store.try_acquire(&mut table, "ws", "/w", &live(), 1000)).expect("first acquire");
    assert_eq!(first.generation, 1);

    let req = AuditedReleaseParams {
        lease_id: first.lease_id,
        action: "release",
        discretionary: false,
        reason: None,
        now_ms: 2000,
        owner_auth: None,
        run_decide: true,
    };
    under_state_lock_for_tests(|| release_table_audited_blocking(&store, &writer, &mut table, &req, Some(&finished())))
        .expect("release");

    let second = under_state_lock_for_tests(|| store.try_acquire(&mut table, "ws", "/w", &live(), 3000))
        .expect("second acquire");
    assert_eq!(second.generation, 2);
    assert_eq!(table.generations.get("ws").copied(), Some(2));
    drop(writer);
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn single_writer_and_concurrent_release_never_collide() {
    let root = std::env::temp_dir().join(format!("hc-single-writer-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().expect("dirs");
    let core = crate::runtime::Core::start(paths, crate::api::CoreInfo { id: "test".into(), name: "test".into() })
        .expect("start core");
    let mut lease_ids = Vec::new();
    {
        let mut st = core.lock();
        let store = Store::new(&core.paths.state.join(crate::orchestration::DIR));
        for i in 0..4 {
            let ws = format!("ws-{i}");
            let t = TerminalFacts {
                address: format!("t{i}"),
                state: TerminalState::Live,
                pid: 100 + i,
                started_ms: 1000,
                exit_code: None,
                signal: None,
            };
            let lease = store.try_acquire(&mut st.orchestration.leases, &ws, "/w", &t, 1000).expect("acquire");
            lease_ids.push((lease.lease_id, t));
        }
        st.orchestration.save_dirty();
    }
    core.flush_saved().await.expect("initial flush");

    let mut handles = Vec::new();
    for (lease_id, mut t) in lease_ids {
        let core = core.clone();
        t.state = TerminalState::Finished;
        t.exit_code = Some(0);
        handles.push(tokio::spawn(async move {
            let req = AuditedReleaseParams {
                lease_id,
                action: "release",
                discretionary: false,
                reason: None,
                now_ms: 2000,
                owner_auth: None,
                run_decide: true,
            };
            release_audited_async(&core, req, Some(t)).await
        }));
    }
    for h in handles {
        assert_eq!(h.await.expect("join").expect("release"), ReleaseOutcome::Released);
    }
    let orch_dir = core.paths.state.join(crate::orchestration::DIR);
    let entries: Vec<_> = std::fs::read_dir(&orch_dir)
        .expect("read dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(entries.is_empty(), "no stray temp files");
    assert!(core.lock().orchestration.leases.leases.is_empty());
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn owner_auth_accepts_only_the_current_generation_and_matching_digest() {
    let (store, root) = scratch();
    let record = LeaseRecord {
        lease_id: "0123456789abcdef01234567".into(),
        generation: 3,
        capability_digest: "ab".repeat(32),
        workspace_id: "ws".into(),
        path: "/w".into(),
        terminal: "t7".into(),
        pid: 42,
        started_ms: 100,
        mode: LeaseMode::Write,
        created_ms: 1000,
        expires_ms: 2000,
        verification: Verification::Active,
        blocked: None,
    };
    let mut table = Table::default();
    table.leases.insert(record.lease_id.clone(), record);
    let params = |generation: Option<u64>, digest: Option<String>| AuditedReleaseParams {
        lease_id: "0123456789abcdef01234567".into(),
        action: "release",
        discretionary: false,
        reason: None,
        now_ms: 1500,
        owner_auth: Some(OwnerAuth { generation, capability_digest: digest }),
        run_decide: false,
    };
    let good = "ab".repeat(32);
    for (generation, digest, accepted) in [
        (Some(3), Some(good.clone()), true),
        (Some(2), Some(good.clone()), false),
        (Some(3), Some("cd".repeat(32)), false),
        (Some(3), None, false),
        (None, Some(good.clone()), false),
    ] {
        let result = super::release::check_release_preconditions(&table, &store, &params(generation, digest), None);
        assert_eq!(result.is_ok(), accepted, "generation {generation:?} accepted={accepted}: {result:?}");
        if !accepted {
            assert_eq!(result.unwrap_err().kind, KIND_FORBIDDEN);
        }
    }
    let _ = std::fs::remove_dir_all(root);
}
