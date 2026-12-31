use super::*;
use crate::api::CoreInfo;
use crate::orchestration::core_sm::NodeState;
use crate::orchestration::run::sample_record;
use crate::paths::Paths;
use crate::runtime::Core;
use crate::runtime::TerminalObservation;
use crate::terminals::{NewTerminal, Registry};
use std::path::PathBuf;
use std::process::Command as StdCommand;

pub(crate) fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    crate::orchestration::run::with_lock(f)
}

mod acceptance_tests {
    use super::super::*;
    use super::with_lock;
    use crate::api::CoreInfo;
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::sample_record;
    use crate::paths::Paths;
    use crate::runtime::Core;
    use crate::runtime::TerminalObservation;
    use crate::terminals::{NewTerminal, Registry};

    fn core_for(tag: &str) -> (std::sync::Arc<Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-report-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        (core, root)
    }

    fn terminal_with_output(core: &Core, output: &str) -> Terminal {
        let settings = crate::config::load(&core.paths.config).expect("settings");
        let mut st = core.lock();
        let id = st
            .reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        let mut screen = ghostty_vt::Terminal::new(80, 24, settings.history_bytes());
        screen.write(output.as_bytes());
        st.screens.insert(id, screen);
        st.reg.terminals[&id].clone()
    }

    fn runs_with_terminal(terminal: &Terminal) -> crate::orchestration::core_store::CoreStore {
        let mut record = sample_record(NodeState::Verifying);
        record.terminal = Some(terminal.address.clone());
        let mut runs = crate::orchestration::core_store::CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Verifying);
        runs
    }

    #[test]
    fn captured_without_a_reporting_command() {
        let (core, _root) = core_for("capture");
        let terminal = terminal_with_output(&core, "build ok\ntests 4 passed\nevidence: abc123\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let Captured::Body(body) = &captured else { panic!("a body, got {captured:?}") };
        assert!(body.contains("build ok") && body.contains("tests 4 passed") && body.contains("evidence: abc123"));
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, location } = outcome else { panic!("stored, got {outcome:?}") };
        assert_eq!(attempt, 1);
        assert_eq!(location, format!("reports/{run_id}-1.txt"));
        let stored =
            std::fs::read(bodies_dir(&core.paths.state).join(format!("{run_id}-1.txt"))).expect("body on disk");
        assert_eq!(stored.as_slice(), body.as_bytes());
        let (status, report) = disposition_of(&runs, &run_id, 1).expect("record");
        assert_eq!(status, ReportStatus::Preserved);
        assert_eq!(report.location.as_deref(), Some(location.as_str()));
        assert!(crate::orchestration::run::verdict::report_disposed(runs.get(&run_id, 1).expect("record")));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn silence_after_the_last_turn_is_absent() {
        let (core, _root) = core_for("silence");
        let terminal = terminal_with_output(&core, "");
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        assert!(matches!(captured, Captured::Empty { .. }), "silence is reliably empty: {captured:?}");
        let mut runs = runs_with_terminal(&terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::AbsentConfirmed { run_id, attempt } = outcome else {
            panic!("silence is disposed automatically: {outcome:?}")
        };
        assert_eq!(attempt, 1);
        let record = runs.get(&run_id, 1).expect("record");
        assert_eq!(record.report.status, ReportStatus::AbsentConfirmed);
        assert_eq!(record.report.location, None, "absence never invents a body location");
        assert_eq!(record.report.reason.as_deref(), Some(EMPTY_REASON));
        assert!(
            record.report.confirmation_basis.as_deref().is_some_and(|basis| basis.contains(&terminal.address)),
            "Core basis names the read terminal: {:?}",
            record.report.confirmation_basis
        );
        assert!(crate::orchestration::run::verdict::report_disposed(record));
        assert!(!bodies_dir(&core.paths.state).join(format!("{run_id}-1.txt")).exists());
        let before = serde_json::to_vec(record).unwrap();
        let repeat = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("repeat");
        assert_eq!(repeat, CaptureOutcome::Already(1));
        assert_eq!(serde_json::to_vec(runs.get(&run_id, 1).unwrap()).unwrap(), before);

        let mut fresh = runs.get(&run_id, 1).unwrap().clone();
        fresh.report = Report::default();
        assert!(record_absent_from_capture(&mut fresh, &Captured::Body("body".into()), "basis").is_err());
        assert!(
            record_absent_from_capture(&mut fresh, &Captured::Unavailable { reason: "read failed".into() }, "basis")
                .is_err()
        );
        assert!(record_absent_from_capture(&mut fresh, &Captured::Empty { basis: "b".into() }, "  ").is_err());
        assert_eq!(fresh.report.status, ReportStatus::Unknown);
        let mut already_disposed = runs.get(&run_id, 1).unwrap().clone();
        assert!(record_absent_from_capture(&mut already_disposed, &captured, "basis").is_err());
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn unreadable_or_ambiguous_capture_stays_unknown_without_fabricating_evidence() {
        let (core, _root) = core_for("unreadable");
        let mut bad_address = terminal_with_output(&core, "");
        bad_address.address = "not-a-terminal-id".into();
        let mut runs = runs_with_terminal(&bad_address);
        let run_id = runs.runs().keys().next().unwrap().clone();
        let captured = trailing_in_state(&core, &core.lock(), &bad_address);
        assert!(matches!(captured, Captured::Unavailable { .. }), "{captured:?}");
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &bad_address, &captured)).expect("capture");
        assert!(matches!(outcome, CaptureOutcome::Unavailable { attempt: 1, .. }), "{outcome:?}");
        let record = runs.get(&run_id, 1).unwrap();
        assert_eq!(record.report.status, ReportStatus::Unknown);
        assert!(!crate::orchestration::run::verdict::report_disposed(record));

        let terminal_no_screen = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("terminal");
            assert!(!core.snapshot_path(id).exists());
            st.reg.terminals[&id].clone()
        };
        let mut runs_missing = runs_with_terminal(&terminal_no_screen);
        let missing_id = runs_missing.runs().keys().next().unwrap().clone();
        let captured_missing = trailing_in_state(&core, &core.lock(), &terminal_no_screen);
        assert!(matches!(captured_missing, Captured::Unavailable { .. }), "{captured_missing:?}");
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs_missing, &terminal_no_screen, &captured_missing))
            .expect("capture");
        assert!(matches!(outcome, CaptureOutcome::Unavailable { attempt: 1, .. }));
        assert!(!crate::orchestration::run::verdict::report_disposed(runs_missing.get(&missing_id, 1).unwrap()));
        assert!(!bodies_dir(&core.paths.state).exists(), "unreadable capture writes no body file");

        let terminal_shared = terminal_with_output(&core, "shared\n");
        let mut ambiguous_runs = runs_with_terminal(&terminal_shared);
        let first_id = ambiguous_runs.runs().keys().next().unwrap().clone();
        let mut second = sample_record(NodeState::Verifying);
        second.run_id = "second-run-sharing-terminal".into();
        second.node_uuid = "node-second".into();
        second.agent_uuid = "agent-second".into();
        second.terminal = Some(terminal_shared.address.clone());
        crate::orchestration::run::test_seed_run_unchecked(&mut ambiguous_runs, second, NodeState::Verifying);
        let outcome = with_lock(|| {
            let captured = trailing_in_state(&core, &core.lock(), &terminal_shared);
            capture_at_settle(&core, &mut ambiguous_runs, &terminal_shared, &captured)
        })
        .expect("capture");
        assert_eq!(outcome, CaptureOutcome::Ambiguous);
        assert!(!crate::orchestration::run::verdict::report_disposed(ambiguous_runs.get(&first_id, 1).unwrap()));
        assert!(!crate::orchestration::run::verdict::report_disposed(
            ambiguous_runs.get("second-run-sharing-terminal", 1).unwrap()
        ));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[tokio::test]
    async fn persist_captured_is_idempotent_isolated_and_keeps_failed_reads_unknown() {
        let (core, root) = core_for("persist-captured");
        let run_id = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("terminal");
            let terminal = st.reg.terminals[&id].clone();
            let mut record = sample_record(NodeState::Verifying);
            record.terminal = Some(terminal.address.clone());
            let run_id = record.run_id.clone();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Verifying);
            run_id
        };
        let absent =
            persist_captured(&core, &run_id, 1, &Captured::Empty { basis: "Core read empty settle screen".into() })
                .await;
        assert!(matches!(absent, CaptureOutcome::AbsentConfirmed { .. }), "{absent:?}");
        let late = persist_captured(&core, &run_id, 1, &Captured::Body("late output".into())).await;
        assert_eq!(late, CaptureOutcome::Already(1), "a later job cannot overwrite a recorded disposition");
        {
            let st = core.lock();
            let record = st.orchestration.core.get(&run_id, 1).expect("record");
            assert_eq!(record.report.status, ReportStatus::AbsentConfirmed);
            assert!(record.report.location.is_none());
            assert!(crate::orchestration::run::verdict::report_disposed(record));
        }
        assert!(!bodies_dir(&core.paths.state).join(format!("{run_id}-1.txt")).exists());

        {
            let mut st = core.lock();
            let mut next = st.orchestration.core.get(&run_id, 1).expect("record").clone();
            next.attempt = 2;
            next.report = Report::default();
            crate::orchestration::run::test_seed_run_unchecked(&mut st.orchestration.core, next, NodeState::Verifying);
        }
        let stale = persist_captured(&core, &run_id, 1, &Captured::Body("attempt 1 text".into())).await;
        assert_eq!(stale, CaptureOutcome::NoRun, "attempt 1 capture cannot satisfy attempt 2");
        let failed =
            persist_captured(&core, &run_id, 2, &Captured::Unavailable { reason: "snapshot unreadable".into() }).await;
        assert!(matches!(failed, CaptureOutcome::Unavailable { attempt: 2, .. }));
        let st = core.lock();
        let current = st.orchestration.core.get(&run_id, 2).expect("attempt 2 record");
        assert_eq!(current.report.status, ReportStatus::Unknown);
        assert!(!crate::orchestration::run::verdict::report_disposed(current));
        drop(st);
        let body_written = persist_captured(&core, &run_id, 2, &Captured::Body("attempt 2 output\n".into())).await;
        assert!(matches!(body_written, CaptureOutcome::Stored { attempt: 2, .. }), "{body_written:?}");
        let meta = load_result_file_record(&core.paths.state, &run_id, 2)
            .expect("meta loads")
            .expect("persist_captured writes ResultFileRecord metadata");
        assert_eq!(meta.run_id, run_id);
        assert_eq!(meta.attempt, 2);
        assert_eq!(meta.state, ResultFileState::Complete);
        assert!(!meta.incomplete);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn persist_captured_publishes_a_long_result_to_the_parent_files_dir() {
        let (core, root) = core_for("publish-long");
        let (run_id, parent_dir) = {
            let mut st = core.lock();
            let parent_id = st
                .reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("parent terminal");
            let parent_address = st.reg.terminals[&parent_id].address.clone();
            let parent_dir = crate::put::dir(&core.paths.state, parent_id);
            let mut record = sample_record(NodeState::Verifying);
            record.parent_terminal = Some(parent_address);
            let run_id = record.run_id.clone();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Verifying);
            (run_id, parent_dir)
        };
        let body = format!("{}\n", "x".repeat(RESULT_PUBLISH_MIN_BYTES));
        let outcome = persist_captured(&core, &run_id, 1, &Captured::Body(body)).await;
        assert!(matches!(outcome, CaptureOutcome::Stored { attempt: 1, .. }), "{outcome:?}");

        let record = load_result_file_record(&core.paths.state, &run_id, 1)
            .expect("meta loads")
            .expect("published result metadata");
        assert_eq!(record.state, ResultFileState::Published);
        let link = record.parent_link.as_deref().expect("parent-visible link");
        assert_eq!(link, parent_dir.join(format!("{run_id}-1.txt")).to_str().unwrap());
        assert!(std::fs::metadata(link).unwrap().permissions().readonly());
        assert!(std::fs::read(link).unwrap().len() >= RESULT_PUBLISH_MIN_BYTES);

        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn persist_captured_marks_truncated_result_incomplete_through_publish() {
        let (core, root) = core_for("publish-truncated");
        let (run_id, parent_dir) = {
            let mut st = core.lock();
            let parent_id = st
                .reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("parent terminal");
            let parent_address = st.reg.terminals[&parent_id].address.clone();
            let parent_dir = crate::put::dir(&core.paths.state, parent_id);
            let mut record = sample_record(NodeState::Verifying);
            record.parent_terminal = Some(parent_address);
            let run_id = record.run_id.clone();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Verifying);
            (run_id, parent_dir)
        };
        let body = format!("{}\n", "y".repeat(REPORT_BODY_MAX_BYTES + 128));
        let outcome = persist_captured(&core, &run_id, 1, &Captured::Body(body)).await;
        assert!(matches!(outcome, CaptureOutcome::Stored { attempt: 1, .. }), "{outcome:?}");

        let record = load_result_file_record(&core.paths.state, &run_id, 1)
            .expect("meta loads")
            .expect("truncated result metadata");
        assert_eq!(record.state, ResultFileState::Published);
        assert!(record.incomplete, "truncated capture keeps incomplete marker");
        let link = record.parent_link.as_deref().expect("parent-visible link");
        assert_eq!(link, parent_dir.join(format!("{run_id}-1.txt")).to_str().unwrap());
        assert_eq!(std::fs::read(link).unwrap().len(), REPORT_BODY_MAX_BYTES);

        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn the_body_is_capped_and_stored_beside_the_record() {
        let (core, _root) = core_for("cap");
        let long = "x".repeat(REPORT_BODY_MAX_BYTES + 4096);
        let terminal = terminal_with_output(&core, &long);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let mut runs = runs_with_terminal(&terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, location } = outcome else { panic!("stored") };
        assert!(location.ends_with(&format!("{run_id}-{attempt}.txt")));
        let stored =
            std::fs::read(bodies_dir(&core.paths.state).join(format!("{run_id}-{attempt}.txt"))).expect("body");
        assert_eq!(stored.len(), REPORT_BODY_MAX_BYTES, "kept from the end within the cap");
        let (status, report) = disposition_of(&runs, &run_id, attempt).expect("record");
        assert_eq!(status, ReportStatus::Preserved);
        assert!(
            report.reason.as_deref().is_some_and(|r| r.contains("truncated")),
            "the cap is recorded: {:?}",
            report.reason
        );
        let record = runs.get(&run_id, attempt).expect("record");
        let serialized = serde_json::to_vec(record).expect("serializes");
        assert!(serialized.len() < 1024, "runs.json carries no body: {} bytes", serialized.len());
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn the_tail_is_taken_at_settle() {
        let (core, _root) = core_for("tail");
        let terminal = terminal_with_output(&core, "progress 1\nprogress 2\nFINAL: all done, leftovers in out/\n");
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let Captured::Body(body) = captured else { panic!("a body exists, got {captured:?}") };
        assert!(body.contains("FINAL: all done, leftovers in out/"), "the settle-time tail, whole: {body:?}");
        assert!(body.contains("progress 1"), "the screen holds the run's output history");
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn a_report_for_attempt_n_cannot_satisfy_attempt_n_plus_1() {
        let (core, _root) = core_for("attempt");
        let terminal = terminal_with_output(&core, "attempt one body\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, .. } = outcome else { panic!("stored") };
        assert_eq!(attempt, 1);
        let record = runs.get(&run_id, 1).expect("record").clone();
        assert!(bound_to_own_attempt(&record));
        let mut retry = record;
        retry.attempt = 2;
        retry.report = Report::default();
        assert!(!bound_to_own_attempt(&retry) || retry.report.attempt != retry.attempt);
        assert!(!crate::orchestration::run::verdict::report_disposed(&retry));
        let stale = crate::orchestration::run::verdict::record_report(
            &mut retry,
            1,
            ReportStatus::Preserved,
            Some("stale".into()),
            None,
            None,
        );
        assert!(stale.is_err(), "attempt 1's report cannot satisfy attempt 2");
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn a_second_sighting_changes_nothing() {
        let (core, _root) = core_for("idempotent");
        let terminal = terminal_with_output(&core, "the only capture\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let first = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("first");
        let CaptureOutcome::Stored { run_id, .. } = first else { panic!("stored") };
        let before = serde_json::to_vec(runs.get(&run_id, 1).expect("record")).expect("serializes");
        let second = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("second");
        assert_eq!(second, CaptureOutcome::Already(1), "the disposition stands");
        assert_eq!(
            serde_json::to_vec(runs.get(&run_id, 1).expect("record")).expect("serializes"),
            before,
            "nothing is rewritten"
        );
        let stray = terminal_with_output(&core, "no run here\n");
        let stray_captured = trailing_in_state(&core, &core.lock(), &stray);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &stray, &stray_captured)).expect("no run");
        assert_eq!(outcome, CaptureOutcome::NoRun);
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn the_exit_fact_and_the_capture_are_one_observation() {
        let (core, _root) = core_for("exit");
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        let observation = TerminalObservation::from_terminal(&terminal);
        assert!(observation.exit_proven && observation.exit_code == Some(0));
        let mut runs = runs_with_terminal(&terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &Captured::Body("done\n".into())))
            .expect("capture");
        assert!(matches!(outcome, CaptureOutcome::Stored { .. }));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }
}

mod cap_tests {
    #[test]
    fn the_cap_keeps_the_tail_and_survives_utf8_boundaries() {
        let (kept, truncated) = super::super::cap_body(&"a".repeat(super::super::REPORT_BODY_MAX_BYTES));
        assert!(!truncated && kept.len() == super::super::REPORT_BODY_MAX_BYTES);
        let body = format!("{}é", "x".repeat(super::super::REPORT_BODY_MAX_BYTES));
        let (kept, truncated) = super::super::cap_body(&body);
        assert!(truncated);
        assert!(kept.len() <= super::super::REPORT_BODY_MAX_BYTES);
        assert!(kept.ends_with('é'), "the kept tail is whole characters");
    }

    #[test]
    fn result_file_fsm_enforces_transitions_withdrawal_and_24h_expiry() {
        use super::super::{
            RESULT_RETENTION_MS, ResultFileEvent, ResultFileRecord, ResultFileState, expire_result_file,
            transition_result_file, withdraw_parent_link,
        };
        let root = crate::test_tmp().join(format!("hc-result-fsm-{}", crate::platform::random_hex()));
        let rel = super::super::body_file_name("run-1", 1);
        let private = root.join(crate::orchestration::DIR).join(&rel);
        let parent_link = root.join("parent-ro/run-1-1.txt");
        std::fs::create_dir_all(private.parent().unwrap()).unwrap();
        std::fs::create_dir_all(parent_link.parent().unwrap()).unwrap();
        std::fs::write(&private, b"result body").unwrap();
        std::fs::write(&parent_link, b"result body").unwrap();

        let base = ResultFileRecord {
            run_id: "run-1".into(),
            attempt: 1,
            state: ResultFileState::Collecting,
            path: rel,
            incomplete: false,
            parent_link: Some(parent_link.display().to_string()),
            delivered_before_withdraw: true,
            created_ms: 1000,
            updated_ms: 1000,
            expires_ms: 1000 + RESULT_RETENTION_MS,
        };
        assert_eq!(
            transition_result_file(&base, ResultFileEvent::LongResultPublished, true, 1001).unwrap_err().kind,
            "invalid_transition"
        );
        let incomplete = transition_result_file(&base, ResultFileEvent::RestartOrLoss, false, 1002).unwrap();
        assert_eq!(incomplete.state, ResultFileState::Incomplete);
        assert!(incomplete.incomplete);
        assert_eq!(
            transition_result_file(&incomplete, ResultFileEvent::LongResultPublished, false, 1003).unwrap_err().kind,
            "role_denied"
        );
        let pub_incomplete = transition_result_file(&incomplete, ResultFileEvent::LongResultPublished, true, 1004).unwrap();
        assert_eq!(pub_incomplete.state, ResultFileState::Published);
        assert!(pub_incomplete.incomplete, "incomplete marker survives publish");

        let recovered = transition_result_file(&incomplete, ResultFileEvent::GapRecovered, false, 1005).unwrap();
        assert_eq!(recovered.state, ResultFileState::Complete);
        assert!(!recovered.incomplete);

        let mut published = transition_result_file(&recovered, ResultFileEvent::LongResultPublished, true, 1006).unwrap();
        withdraw_parent_link(&mut published, 1007).unwrap();
        assert_eq!(published.state, ResultFileState::Withdrawn);
        assert!(published.parent_link.is_none());
        assert!(published.delivered_before_withdraw, "prior delivery fact remains recorded");
        assert!(!parent_link.exists(), "parent link removed on withdrawal");
        assert!(private.exists(), "private file kept until retention elapses");
        assert_eq!(
            transition_result_file(&published, ResultFileEvent::LongResultPublished, true, 1008).unwrap_err().kind,
            "invalid_transition"
        );
        assert_eq!(
            expire_result_file(&root, &mut published, 1000 + RESULT_RETENTION_MS - 1).unwrap_err().kind,
            "invalid_transition"
        );
        expire_result_file(&root, &mut published, 1000 + RESULT_RETENTION_MS).unwrap();
        assert_eq!(published.state, ResultFileState::Expired);
        assert!(!private.exists(), "private file removed on expiry");
        std::fs::remove_dir_all(root).unwrap();
    }
}

fn core_for(tag: &str) -> (std::sync::Arc<Core>, PathBuf) {
    let root = crate::test_tmp().join(format!("hc-accept-{tag}-{}", crate::platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    (core, root)
}

fn workspace(tag: &str, root: &Path) -> PathBuf {
    let dir = root.join(tag);
    std::fs::create_dir_all(&dir).expect("workspace dir");
    let git = |args: &[&str]| {
        let out = StdCommand::new("git").arg("-C").arg(&dir).args(args).output().expect("git runs");
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.email", "test@example.invalid"]);
    git(&["config", "user.name", "Test"]);
    std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
    git(&["add", "."]);
    git(&["commit", "-m", "one"]);
    dir
}

fn declared(commands: &[&str]) -> Vec<DeclaredCommand> {
    commands.iter().map(|c| DeclaredCommand { command: (*c).to_string() }).collect()
}

fn seed_settled_run(core: &Core, workspace_dir: &Path, acceptance: Vec<String>) -> String {
    let mut record = sample_record(NodeState::Verifying);
    record.workspace_id = Some("ws1".into());
    record.acceptance = acceptance;
    let run_id = record.run_id.clone();
    let ws = crate::orchestration::types::WorkspaceRecord {
        workspace_id: "ws1".into(),
        generation: 1,
        repo_id: "repo1".into(),
        path: workspace_dir.to_string_lossy().into_owned(),
        branch: "main".into(),
        created_ms: 1000,
        common_dir: workspace_dir.join(".git").to_string_lossy().into_owned(),
        name: "ws".into(),
    };
    let mut st = core.lock();
    st.orchestration.workspaces.workspaces.insert("ws1".into(), ws);
    crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Verifying);
    run_id
}

#[tokio::test]
async fn acceptance_runs_in_the_workspace() {
    let (core, root) = core_for("run");
    let dir = workspace("ws", &root);
    let commands = declared(&["touch written-by-acceptance.txt"]);
    let outcomes = run_all(&core, &commands, dir.to_str().expect("utf8"), None).await.expect("ran");
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].exit_code, 0, "the command ran clean: {:?}", outcomes[0]);
    assert!(dir.join("written-by-acceptance.txt").exists(), "the cwd was the workspace");
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn a_command_that_cannot_run_is_a_failure() {
    let (core, root) = core_for("fail");
    let dir = workspace("ws", &root);
    let outcomes = run_all(&core, &declared(&["this-binary-does-not-exist-0dbe31"]), dir.to_str().unwrap(), None)
        .await
        .expect("the answer, not an error");
    assert_eq!(outcomes.len(), 1);
    assert!(outcomes[0].exit_code != 0, "not a pass: {:?}", outcomes[0]);
    assert!(
        outcomes[0].command.contains("this-binary-does-not-exist-0dbe31"),
        "names the command: {:?}",
        outcomes[0].command
    );
    let missing = root.join("no-such-workspace-0dbe31");
    let outcome = run_one(&core, &declared(&["true"])[0], missing.to_str().unwrap(), None)
        .await
        .expect("the answer, not an error");
    let failed = outcome.outcome(&declared(&["true"])[0]);
    assert!(failed.exit_code != 0);
    assert!(failed.command.contains("could not run"), "names why: {:?}", failed.command);
    let outcomes = run_all(&core, &declared(&["sleep 30"]), dir.to_str().unwrap(), Some(1.0)).await.expect("ran");
    assert!(outcomes[0].exit_code != 0);
    assert!(outcomes[0].command.contains("timed out"), "names the timeout: {:?}", outcomes[0].command);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn every_command_must_pass_in_order() {
    let (core, root) = core_for("order");
    let dir = workspace("ws", &root);
    let outcomes = run_all(&core, &declared(&["true", "true"]), dir.to_str().unwrap(), None).await.expect("ran");
    assert!(acceptance_passed(&outcomes), "all zero: {outcomes:?}");
    let outcomes =
        run_all(&core, &declared(&["true", "sh -c 'exit 3'"]), dir.to_str().unwrap(), None).await.expect("ran");
    assert!(!acceptance_passed(&outcomes));
    let failed = outcomes.iter().find(|o| o.exit_code != 0).expect("the failure is recorded");
    assert_eq!(failed.exit_code, 3);
    assert!(failed.command.contains("exit 3"), "the failing command with its code: {:?}", failed.command);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn acceptance_records_keep_failure_facts_without_command_output() {
    let (core, root) = core_for("records");
    let dir = workspace("ws", &root);
    let path = dir.to_str().expect("utf8");

    let passed = run_acceptance_records(&core, &["true".into()], path, None).await.expect("ran");
    assert_eq!(passed.failure_code, None);
    assert_eq!(passed.outcomes.len(), 1);
    assert_eq!(passed.outcomes[0].exit_code, Some(0));
    assert!(!passed.outcomes[0].timed_out && passed.outcomes[0].signal.is_none());

    let failed =
        run_acceptance_records(&core, &["sh -c 'echo secret-output; exit 3'".into(), "true".into()], path, None)
            .await
            .expect("ran");
    assert_eq!(failed.failure_code.as_deref(), Some("command_failed"));
    assert_eq!(failed.outcomes.len(), 1, "the first failure stops the set");
    assert_eq!(failed.outcomes[0].exit_code, Some(3));
    let serialized = serde_json::to_string(&failed.outcomes).expect("serializes");
    assert!(!serialized.contains("secret-output"), "command output is never recorded: {serialized}");

    let timed_out = run_acceptance_records(&core, &["sleep 30".into()], path, Some(0.05)).await.expect("ran");
    assert_eq!(timed_out.failure_code.as_deref(), Some("command_timed_out"));
    assert!(timed_out.outcomes[0].timed_out);
    assert_eq!(timed_out.outcomes[0].exit_code, None);

    let missing = root.join("no-such-workspace-records");
    let unavailable =
        run_acceptance_records(&core, &["true".into()], missing.to_str().unwrap(), None).await.expect("answer");
    assert_eq!(unavailable.failure_code.as_deref(), Some("command_could_not_run"));
    assert!(unavailable.outcomes[0].could_not_run);

    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn an_empty_acceptance_set_is_not_a_pass() {
    assert!(!acceptance_passed(&[]), "no command ran, no evidence");
    let (mut reg, id) = {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal");
        (reg, id)
    };
    reg.finish(id, Some(0), None, "exited", 2000);
    let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
    assert!(observed.exit_proven, "the exit half stands");
    let blocker = acceptance_verdict(&observed, &[]).expect_err("the acceptance half does not");
    assert!(blocker.contains("evidence_not_recorded"), "{blocker}");
}

#[test]
fn exit_zero_with_failing_acceptance_is_not_verified() {
    let (mut reg, id) = {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal");
        (reg, id)
    };
    reg.finish(id, Some(0), None, "exited", 2000);
    let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
    let outcomes = vec![
        AcceptanceOutcome { command: "cargo test --lib".into(), exit_code: 0 },
        AcceptanceOutcome { command: "cargo test --features slow".into(), exit_code: 1 },
    ];
    let blocker = acceptance_verdict(&observed, &outcomes).expect_err("failing acceptance blocks");
    assert!(blocker.contains("cargo test --features slow") && blocker.contains("exit code 1"), "{blocker}");
    let mut record = sample_record(NodeState::Verifying);
    record_acceptance(&mut record, "abc123", &outcomes, 3000);
    assert!(!record.evidence.recorded, "failing acceptance is not recorded evidence");
}

#[tokio::test]
async fn passing_acceptance_with_an_unconfirmed_exit_is_not_verified() {
    let (core, root) = core_for("unconfirmed");
    let dir = workspace("ws", &root);
    let outcomes = run_all(&core, &declared(&["true"]), dir.to_str().unwrap(), None).await.expect("ran");
    assert!(acceptance_passed(&outcomes), "the acceptance half stands: {outcomes:?}");
    let (mut reg, id) = {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), keep: true, ..Default::default() }, 1000)
            .expect("terminal");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(42);
            t.program_started_ms = Some(1500);
        }
        (reg, id)
    };
    reg.finish(id, None, None, "holder_lost", 2000);
    let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
    assert!(!observed.exit_proven, "holder loss is not an exit");
    let blocker = acceptance_verdict(&observed, &outcomes).expect_err("the exit half does not stand");
    assert!(blocker.contains("exit_not_proven"), "{blocker}");
    let mut record = sample_record(NodeState::Verifying);
    record_acceptance(&mut record, "abc123", &outcomes, 3000);
    assert!(record.evidence.recorded, "the acceptance half records");
    let blocker = verdict::verification_blocker(&observed, &outcomes).expect("the pair still refuses");
    assert!(blocker.contains("exit_not_proven"), "{blocker}");
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn the_recorded_evidence_needs_both_facts() {
    let (mut reg, id) = {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal");
        (reg, id)
    };
    reg.finish(id, Some(0), None, "exited", 2000);
    let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
    let outcomes = vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }];
    assert_eq!(acceptance_verdict(&observed, &outcomes), Ok(()), "both facts hold");
    let mut record = sample_record(NodeState::Verifying);
    record_acceptance(&mut record, "abc123", &outcomes, 3000);
    assert!(record.evidence.recorded);
    assert_eq!(record.evidence.commit.as_deref(), Some("abc123"));
}

#[test]
fn unavailable_classification_distinguishes_stopping_from_capacity() {
    let stopping_mid_exec = VerifyRun::Completed {
        before: "aaa".into(),
        after: "aaa".into(),
        dirty_after: Vec::new(),
        outcomes: vec![AcceptanceOutcome {
            command: "true (could not run: unavailable: the core stopped during the exec)".into(),
            exit_code: -1,
        }],
    };
    assert!(decide_verification(stopping_mid_exec).is_none());

    let stopping_pre_exec = VerifyRun::Completed {
        before: "aaa".into(),
        after: "aaa".into(),
        dirty_after: Vec::new(),
        outcomes: vec![AcceptanceOutcome {
            command: "true (could not run: unavailable: the core is stopping)".into(),
            exit_code: -1,
        }],
    };
    assert!(decide_verification(stopping_pre_exec).is_none());

    let capacity = VerifyRun::Completed {
        before: "aaa".into(),
        after: "aaa".into(),
        dirty_after: Vec::new(),
        outcomes: vec![AcceptanceOutcome {
            command: "true (could not run: unavailable: 16 execs are running already)".into(),
            exit_code: -1,
        }],
    };
    let verdict = decide_verification(capacity).expect("capacity rejection parks");
    assert!(!verdict.success);
    assert!(verdict.detail.contains("exec capacity rejected"), "{}", verdict.detail);

    let failed = VerifyRun::Completed {
        before: "aaa".into(),
        after: "aaa".into(),
        dirty_after: Vec::new(),
        outcomes: vec![AcceptanceOutcome { command: "false".into(), exit_code: 1 }],
    };
    let verdict = decide_verification(failed).expect("command failure parks");
    assert!(!verdict.success);
    assert!(verdict.detail.contains("failed with exit code 1"), "{}", verdict.detail);
    assert!(!verdict.detail.contains("exec capacity rejected"), "{}", verdict.detail);

    let dirty = VerifyRun::Dirty { when: "before acceptance", paths: vec!["M file.txt".into()] };
    let verdict = decide_verification(dirty).expect("dirty worktree parks");
    assert!(!verdict.success);
    assert!(verdict.detail.contains("evidence_dirty_worktree"), "{}", verdict.detail);
}

#[tokio::test]
async fn stopping_during_verify_abandons_without_parking() {
    let (core, root) = core_for("stopping");
    let dir = workspace("ws", &root);
    let started = root.join("exec-started");
    let run_id = seed_settled_run(&core, &dir, vec![format!("touch '{}' && sleep 30", started.display())]);

    let selected = candidates(&core);
    assert_eq!(selected.len(), 1);
    let handle = tokio::spawn(verify_one(core.clone(), selected.into_iter().next().unwrap()));

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !started.exists() {
        assert!(tokio::time::Instant::now() < deadline, "acceptance exec did not start in time");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    core.lock().stopping = true;
    core.changed.notify_waiters();
    tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("verify_one stops promptly")
        .expect("verify_one joins cleanly");

    let st = core.lock();
    let record = st.orchestration.core.get(&run_id, 1).expect("record exists");
    assert_eq!(st.orchestration.core.run_state(record), NodeState::Verifying);
    assert!(!record.evidence.recorded);
    assert_eq!(record.evidence.recorded_ms, None);
    assert_eq!(st.orchestration.core.run_wait(record), None);
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn persistence_failure_suppresses_repeat_until_revision_changes() {
    let (core, root) = core_for("suppress");
    let dir = workspace("ws", &root);
    let counter = root.join("count");
    let run_id = seed_settled_run(&core, &dir, vec![format!("echo ran >> '{}'", counter.display())]);
    core.lock().orchestration.core_error =
        Some(crate::rpc::RpcError::new("unreadable", "simulated unreadable", "test"));

    let loop_handle = tokio::spawn(verify_loop(core.clone()));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let count = std::fs::read_to_string(&counter).unwrap_or_default();
        let suppressed = {
            let tracker = core.lock_verification();
            tracker.suppressed.contains_key(&(run_id.clone(), 1)) && tracker.inflight.is_empty()
        };
        if count == "ran\n" && suppressed {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "suppression not recorded: count={count:?}");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    core.changed.notify_waiters();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert_eq!(std::fs::read_to_string(&counter).unwrap_or_default(), "ran\n");
    assert!(candidates(&core).is_empty());

    {
        let mut st = core.lock();
        st.orchestration.core_error = None;
        if let Some(record) = st.orchestration.core.state_mut().runs.get_mut(&run_id) {
            record.updated_ms += 1;
        }
    }
    core.changed.notify_waiters();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let verified = {
            let st = core.lock();
            st.orchestration
                .core
                .get(&run_id, 1)
                .is_some_and(|r| st.orchestration.core.run_state(r) == NodeState::Completed)
        };
        if verified {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "run did not verify after revision change");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    assert_eq!(std::fs::read_to_string(&counter).unwrap_or_default(), "ran\nran\n");
    assert!(candidates(&core).is_empty());
    assert!(core.lock_verification().suppressed.is_empty());

    core.lock().stopping = true;
    core.changed.notify_waiters();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), loop_handle).await;
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn tracked_dirty_worktree_detected_while_untracked_ignored() {
    let root = crate::test_tmp().join(format!("hc-dirty-{}", crate::platform::random_hex()));
    let dir = workspace("ws", &root);
    let path = dir.to_str().expect("utf8");

    assert!(tracked_dirty_async(path).await.expect("clean").is_empty());
    std::fs::write(dir.join("untracked.log"), "noise\n").expect("untracked");
    assert!(tracked_dirty_async(path).await.expect("untracked ignored").is_empty());

    std::fs::write(dir.join("file.txt"), "changed\n").expect("modify tracked");
    let dirty = tracked_dirty_async(path).await.expect("modified tracked");
    assert!(dirty.iter().any(|line| line.contains("file.txt")), "{dirty:?}");

    std::fs::write(dir.join("file.txt"), "one\n").expect("restore");
    std::fs::write(dir.join("staged.txt"), "new\n").expect("staged");
    let out = StdCommand::new("git").args(["-C", path, "add", "staged.txt"]).output().expect("git add");
    assert!(out.status.success());
    let dirty = tracked_dirty_async(path).await.expect("staged");
    assert!(dirty.iter().any(|line| line.contains("staged.txt")), "{dirty:?}");

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn full_status_detects_untracked_worktree_changes() {
    let root = crate::test_tmp().join(format!("hc-dirty-full-{}", crate::platform::random_hex()));
    let dir = workspace("ws", &root);
    let path = dir.to_str().expect("utf8");

    assert!(worktree_dirty_async(path).await.expect("clean").is_empty());
    std::fs::write(dir.join("untracked.log"), "noise\n").expect("untracked");
    let dirty = worktree_dirty_async(path).await.expect("untracked reported");
    assert!(dirty.iter().any(|line| line.contains("untracked.log")), "{dirty:?}");

    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn acceptance_leaving_untracked_file_fails_verification() {
    let (core, root) = core_for("dirty-after");
    let dir = workspace("ws", &root);
    let run_id = seed_settled_run(&core, &dir, vec!["touch leftover.txt".into()]);
    let selected = candidates(&core);
    assert_eq!(selected.len(), 1);
    verify_one(core.clone(), selected.into_iter().next().unwrap()).await;

    let st = core.lock();
    let record = st.orchestration.core.get(&run_id, 1).expect("record");
    assert_eq!(st.orchestration.core.run_state(record), NodeState::Failed, "dirty after acceptance cannot complete");
    assert!(!record.evidence.recorded);
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn an_independent_verifier_signs_a_clean_worktree() {
    let (core, root) = core_for("clean-signoff");
    let dir = workspace("ws", &root);
    let run_id = seed_settled_run(&core, &dir, vec!["true".into()]);
    let selected = candidates(&core);
    assert_eq!(selected.len(), 1);
    verify_one(core.clone(), selected.into_iter().next().unwrap()).await;

    let st = core.lock();
    let record = st.orchestration.core.get(&run_id, 1).expect("record");
    assert_eq!(
        st.orchestration.core.run_state(record),
        NodeState::Completed,
        "the independent verifier signs a clean worktree"
    );
    assert!(record.evidence.recorded, "the entry commit is recorded as evidence");
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn a_nonzero_exit_cannot_complete_even_when_acceptance_passes() {
    let (core, root) = core_for("nonzero-exit");
    let dir = workspace("ws", &root);
    let run_id = seed_settled_run(&core, &dir, vec!["true".into()]);
    {
        let mut st = core.lock();
        let record = st.orchestration.core.state_mut().runs.get_mut(&run_id).expect("record");
        record.last_exit.code = Some(3);
        record.last_exit.observed_ms = Some(2000);
    }
    let selected = candidates(&core);
    assert_eq!(selected.len(), 1);
    verify_one(core.clone(), selected.into_iter().next().unwrap()).await;

    let st = core.lock();
    let record = st.orchestration.core.get(&run_id, 1).expect("record");
    assert_eq!(
        st.orchestration.core.run_state(record),
        NodeState::Failed,
        "nonzero exit cannot complete after passing acceptance"
    );
    assert!(!record.evidence.recorded, "nonzero exit records no evidence");
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}
