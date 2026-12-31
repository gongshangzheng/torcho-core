use super::tests::{remove_root, test_core};
use super::*;

#[test]
fn startup_expires_retained_result_files() {
    use crate::orchestration::report::{
        ResultFileRecord, ResultFileState, body_file_name, load_result_file_record, save_result_file_record,
    };
    let root = crate::test_tmp().join(format!("hc-start-expire-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
    };
    paths.create_dirs().expect("dirs");
    let state_dir = paths.state.clone();
    let run_id = "run-expired";
    let rel = body_file_name(run_id, 1);
    let private = state_dir.join(crate::orchestration::DIR).join(&rel);
    std::fs::create_dir_all(private.parent().unwrap()).unwrap();
    std::fs::write(&private, b"old result").unwrap();
    save_result_file_record(
        &state_dir,
        &ResultFileRecord {
            run_id: run_id.into(),
            attempt: 1,
            state: ResultFileState::Complete,
            path: rel,
            incomplete: false,
            parent_link: None,
            delivered_before_withdraw: false,
            created_ms: 0,
            updated_ms: 0,
            expires_ms: 0,
        },
    )
    .unwrap();

    let core =
        Core::start(paths, crate::api::CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
    let expired = load_result_file_record(&state_dir, run_id, 1).unwrap().expect("expired record");
    assert_eq!(expired.state, ResultFileState::Expired);
    assert!(!private.exists(), "startup removed the expired private result");
    drop(core);
    remove_root(&root);
}

/// The wiring, not the handler: a terminal that exits reaches its run only
/// because `Core::record_finish` hands the observed record to the run side.
#[test]
fn a_finish_reaches_its_run_through_record_finish() {
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::sample_record;
    let (core, root) = test_core();
    let mut st = core.lock();
    let id = st
        .reg
        .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
        .expect("terminal");
    {
        let terminal = st.reg.terminals.get_mut(&id).expect("record");
        terminal.pid = Some(41);
        terminal.program_started_ms = Some(1500);
    }
    let mut run = sample_record(NodeState::Active);
    run.terminal = Some(st.reg.terminals[&id].address.clone());
    crate::orchestration::run::test_add_run(&mut st.orchestration.core, run.clone(), NodeState::Active);
    let schema_before: Vec<String> = serde_json::to_value(&st.reg.terminals[&id])
        .expect("terminal serializes")
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect();
    core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
    let recorded = st.orchestration.core.get(&run.run_id, 1).expect("the run is still recorded");
    assert_eq!(
        st.orchestration.core.run_state(recorded),
        NodeState::Verifying,
        "the finish moved the run through the hook"
    );
    assert_eq!(recorded.last_exit.code, Some(0), "the observed exit fact is recorded");
    assert!(recorded.last_exit.observed_ms.is_some());
    let schema_after: Vec<String> = serde_json::to_value(&st.reg.terminals[&id])
        .expect("terminal serializes")
        .as_object()
        .expect("an object")
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        schema_after, schema_before,
        "the terminal schema gains no field from the run hook (I13); Registry::finish owns the values"
    );
    drop(st);
    drop(core);
    remove_root(&root);
}

/// The capture wiring: the same settle observation also captures the trailing
/// output in memory and dispatches off-lock report persistence without blocking
/// `Core.state`, storing the report body beside the record.
#[tokio::test]
async fn a_settle_captures_the_report_body_beside_the_record() {
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::report::bodies_dir;
    use crate::orchestration::run::{ReportStatus, sample_record};
    let (core, root) = test_core();
    let jobs_rx = core.jobs_rx.lock().unwrap().take().expect("jobs_rx");
    let jobs_task = tokio::spawn(core.clone().run_jobs(jobs_rx));
    let (run_id, id) = {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        {
            let terminal = st.reg.terminals.get_mut(&id).expect("record");
            terminal.pid = Some(41);
            terminal.program_started_ms = Some(1500);
        }
        let settings = crate::config::load(&core.paths.config).expect("settings");
        let mut screen = ghostty_vt::Terminal::new(80, 24, settings.history_bytes());
        screen.write(b"build ok\r\nevidence: abc123\r\n");
        st.screens.insert(id, screen);
        let mut run = sample_record(NodeState::Active);
        run.terminal = Some(st.reg.terminals[&id].address.clone());
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run.clone(), NodeState::Active);
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        let settled = st.orchestration.core.get(&run.run_id, 1).expect("the run settled");
        assert_eq!(st.orchestration.core.run_state(settled), NodeState::Verifying);
        (run.run_id, id)
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let settled = loop {
        let current = { core.lock().orchestration.core.get(&run_id, 1).expect("record").clone() };
        if current.report.status == ReportStatus::Preserved {
            break current;
        }
        assert!(tokio::time::Instant::now() < deadline, "report persistence job did not complete");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    let location = settled.report.location.clone().expect("the location names the body");
    let name = location.rsplit('/').next().expect("a file name");
    let stored = std::fs::read(bodies_dir(&core.paths.state).join(name)).expect("the body beside the record");
    let text = String::from_utf8(stored).expect("text");
    assert!(text.contains("build ok") && text.contains("evidence: abc123"), "the trailing output: {text:?}");
    // A second sighting of the same finish re-captures nothing.
    {
        let mut st = core.lock();
        let before = serde_json::to_vec(&settled).expect("serializes");
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        let after = st.orchestration.core.get(&run_id, 1).expect("record");
        assert_eq!(serde_json::to_vec(after).expect("serializes"), before, "idempotent across a second sighting");
    }
    jobs_task.abort();
    let _ = jobs_task.await;
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn a_silent_settle_disposes_absent_confirmed_without_any_report_command() {
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::report::bodies_dir;
    use crate::orchestration::run::{ReportStatus, sample_record};
    let (core, root) = test_core();
    let jobs_rx = core.jobs_rx.lock().unwrap().take().expect("jobs_rx");
    let jobs_task = tokio::spawn(core.clone().run_jobs(jobs_rx));
    let run_id = {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        {
            let terminal = st.reg.terminals.get_mut(&id).expect("record");
            terminal.pid = Some(42);
            terminal.program_started_ms = Some(1500);
        }
        let settings = crate::config::load(&core.paths.config).expect("settings");
        st.screens.insert(id, ghostty_vt::Terminal::new(80, 24, settings.history_bytes()));
        let mut run = sample_record(NodeState::Active);
        run.terminal = Some(st.reg.terminals[&id].address.clone());
        let run_id = run.run_id.clone();
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        assert_eq!(
            st.orchestration.core.get(&run_id, 1).unwrap().report.status,
            ReportStatus::Unknown,
            "disposition is persisted by the async job, not fabricated inline"
        );
        run_id
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let done = {
            let st = core.lock();
            let current = st.orchestration.core.get(&run_id, 1).expect("record").clone();
            current.report.status == ReportStatus::AbsentConfirmed
        };
        if done {
            let st = core.lock();
            let current = st.orchestration.core.get(&run_id, 1).expect("record");
            assert_eq!(current.report.reason.as_deref(), Some(crate::orchestration::report::EMPTY_REASON));
            assert!(current.report.location.is_none());
            assert!(crate::orchestration::run::verdict::report_disposed(current));
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "absent-confirmed job did not complete");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(!bodies_dir(&core.paths.state).join(format!("{run_id}-1.txt")).exists());
    jobs_task.abort();
    let _ = jobs_task.await;
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn an_unreadable_settle_screen_leaves_report_unknown_and_unreclaimed() {
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::report::{self, CaptureOutcome, bodies_dir};
    use crate::orchestration::run::{ReportStatus, sample_record};
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().expect("jobs_rx");
    let run_id = {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        {
            let terminal = st.reg.terminals.get_mut(&id).expect("record");
            terminal.pid = Some(43);
            terminal.program_started_ms = Some(1500);
        }
        assert!(!core.snapshot_path(id).exists(), "no screen and no snapshot on disk");
        let mut run = sample_record(NodeState::Active);
        run.terminal = Some(st.reg.terminals[&id].address.clone());
        let run_id = run.run_id.clone();
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        run_id
    };
    let captured_job = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(job) = jobs_rx.recv().await
                && matches!(job, crate::notes::Job::PersistReport { .. })
            {
                break job;
            }
        }
    })
    .await
    .expect("settle enqueues capture job even when capture is unavailable");
    let crate::notes::Job::PersistReport { run_id: job_run_id, attempt, captured } = captured_job else {
        unreachable!()
    };
    assert_eq!(job_run_id, run_id);
    let outcome = report::persist_captured(&core, &job_run_id, attempt, &captured).await;
    assert!(matches!(outcome, CaptureOutcome::Unavailable { .. }), "{outcome:?}");
    let st = core.lock();
    let record = st.orchestration.core.get(&run_id, 1).expect("record");
    assert_eq!(record.report.status, ReportStatus::Unknown);
    assert!(!crate::orchestration::run::verdict::report_disposed(record));
    assert!(!bodies_dir(&core.paths.state).exists());
    drop(st);
    drop(core);
    remove_root(&root);
}

/// R1: finishing a plain terminal with no bound run short-circuits immediately
/// on `Finish::Ignored` without reading screens, persisting reports, or
/// publishing orchestration docs.
#[test]
fn plain_terminal_finish_short_circuits() {
    let (core, root) = test_core();
    let mut jobs_rx = core.jobs_rx.lock().unwrap().take().expect("jobs_rx");
    {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        let settings = crate::config::load(&core.paths.config).expect("settings");
        let mut screen = ghostty_vt::Terminal::new(80, 24, settings.history_bytes());
        screen.write(b"plain terminal output\r\n");
        st.screens.insert(id, screen);
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        assert!(st.orchestration.docs_published.is_empty(), "plain terminal finish must not publish docs");
    }
    while let Ok(job) = jobs_rx.try_recv() {
        assert!(
            !matches!(job, crate::notes::Job::PersistReport { .. }),
            "plain terminal finish must not enqueue PersistReport"
        );
    }
    assert!(
        !crate::orchestration::report::bodies_dir(&core.paths.state).exists(),
        "plain terminal finish must not create reports dir"
    );
    drop(core);
    remove_root(&root);
}

/// The startup reconcile is wired into `Core::start`, after adoption, and the
/// guard keeps a second call in the same boot from reclassifying.
#[test]
fn startup_reconciles_loaded_runs_once() {
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::{Outcome, sample_record};
    let root = std::env::temp_dir().join(format!("hc-startup-reconcile-{}", platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let (loaded, remote) = {
        let mut run = sample_record(NodeState::Active);
        run.terminal = Some("t999".into());
        run.workspace_id = None;
        let mut far = sample_record(NodeState::Active);
        far.run_id = "0123456789abcdef01234570".into();
        far.node_uuid = "node-0123456789abcdef01234570".into();
        far.agent_uuid = "agent-0123456789abcdef01234570".into();
        far.terminal = Some("rohan/t4".into());
        far.machine = Some("rohan-host".into());
        std::fs::create_dir_all(paths.state.join(crate::orchestration::DIR)).unwrap();
        let mut store = crate::orchestration::core_store::CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
        crate::orchestration::run::test_add_run(&mut store, far.clone(), NodeState::Active);
        store.save(&paths.state.join(crate::orchestration::DIR)).unwrap();
        (run, far)
    };
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    let reconciled = {
        let st = core.lock();
        st.orchestration.core.get(&loaded.run_id, 1).expect("the record loaded").clone()
    };
    assert_eq!(
        reconciled.outcome,
        Some(Outcome::Missing),
        "Core::start classified the loaded run, so the reconcile ran before the core served anything"
    );
    assert_eq!(
        core.lock().orchestration.core.run_state(&reconciled),
        NodeState::Waiting,
        "recovery parks unobservable missing active runs in waiting; it never leaves active or verifies"
    );
    assert_eq!(
        core.lock().orchestration.core.run_park_cause(&reconciled),
        Some(crate::orchestration::run::ParkCause::NoTerminalToAdopt),
    );
    assert_eq!(
        core.lock().orchestration.core.run_wait(&reconciled).map(|wait| wait.wait_cause),
        Some(crate::orchestration::types::WaitReason::NeedsAuthority),
    );
    let waiting = {
        let st = core.lock();
        st.orchestration.core.get(&remote.run_id, 1).expect("the remote record loaded").clone()
    };
    assert_eq!(
        waiting, remote,
        "a run on a machine whose line has not been dialed yet is left untouched at startup, not parked"
    );
    let before = {
        let st = core.lock();
        serde_json::to_vec(&st.orchestration.core.runs().values().collect::<Vec<_>>()).expect("serializes")
    };
    core.reconcile_runs(&mut core.lock(), None);
    let after = {
        let st = core.lock();
        serde_json::to_vec(&st.orchestration.core.runs().values().collect::<Vec<_>>()).expect("serializes")
    };
    assert_eq!(after, before, "a second pass in the same boot changes nothing");
    drop(core);
    remove_root(&root);
}

/// I24 through the daemon, not through the function: `Core::start` reconciles
/// the loaded runs and only then publishes the fact, and admission refuses every
/// leaf on the same records while that fact is false.
#[test]
fn startup_reconciles_before_admission() {
    use crate::orchestration::admission::{self, Facts, Sample, Target};
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::graph;
    use crate::orchestration::run::sample_record;
    use std::collections::BTreeMap;

    let root = std::env::temp_dir().join(format!("hc-startup-admission-{}", platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let seeded = {
        let mut run = sample_record(NodeState::Active);
        run.terminal = Some("t999".into());
        run.task.change = "c".into();
        run.task.leaf = "id-1.9".into();
        run.repo_id = Some("repo1".into());
        run.claim = Some(crate::orchestration::run::ClaimSnapshot {
            scope: crate::orchestration::run::ClaimScope::Proven,
            files: vec!["z.rs".into()],
            resources: Vec::new(),
            position: Some("1.9".into()),
        });
        std::fs::create_dir_all(paths.state.join(crate::orchestration::DIR)).unwrap();
        let mut store = crate::orchestration::core_store::CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut store, run.clone(), NodeState::Active);
        store.save(&paths.state.join(crate::orchestration::DIR)).unwrap();
        run
    };
    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    assert!(core.startup_reconciled(), "Core::start publishes the reconcile before it returns");
    let classified = { core.lock().orchestration.core.get(&seeded.run_id, 1).expect("the record loaded").clone() };
    assert_eq!(
        classified.outcome,
        Some(crate::orchestration::run::Outcome::Missing),
        "the reconcile ran first: the loaded run was classified before any admission pass"
    );

    let document = serde_json::json!({
        "change": "c",
        "graph": {"sourceSha256": "0000000000000000000000000000000000000000000000000000000000000000", "nodes": [
            {"id": "id-1.1", "position": "1.1", "title": "A", "role": "leaf", "state": "TODO",
             "files": ["a.rs"], "resources": [], "entry": {"ready": true, "blockedBy": []},
             "delivery": {"delivered": false, "closed": false, "cancelled": false}},
            {"id": "id-1.9", "position": "1.9", "title": "Z", "role": "leaf", "state": "TODO",
             "files": ["z.rs"], "resources": [], "entry": {"ready": true, "blockedBy": []},
             "delivery": {"delivered": false, "closed": false, "cancelled": false}}
        ], "diagnostics": []}
    })
    .to_string();
    let runner: &graph::Runner<'_> = &move |checkout: &std::path::Path, invocation: &graph::Invocation| graph::Run {
        command: graph::command(checkout, invocation),
        status: Some(0),
        stdout: match invocation {
            graph::Invocation::Tspec(args)
                if args.first().map(String::as_str) == Some("change")
                    && args.get(1).map(String::as_str) == Some("validate") =>
            {
                r#"{"items":[{"id":"c","valid":true,"issues":[]}]}"#.to_string()
            }
            _ => document.clone(),
        },
        stderr: String::new(),
    };
    let sample = |terminals: u32, now_ms: u64| {
        Ok(Sample {
            host: None,
            load1: 0.1,
            load5: 0.1,
            cpus: 4,
            available_bytes: 8 << 30,
            cpu_free_percent: 100,
            live_run_terminals: Some(terminals),
            sampled_ms: now_ms,
        })
    };
    let targets = vec![Target { repo_id: "repo1".into(), checkout: root.clone(), change: "c".into() }];

    // The same records with the fact withheld: every leaf is refused by name.
    let withheld = {
        let st = core.lock();
        let facts = Facts::gather(
            &st,
            false,
            now_ms(),
            BTreeMap::new(),
            &crate::orchestration::authority::AuthorityStore::new(),
        );
        let graphs = BTreeMap::from([(
            "c".to_string(),
            graph::read(&graph::Target { checkout: &root, change: "c" }, runner).map(|leaves| graph::GraphFacts {
                leaves,
                accepted: graph::accepted(&graph::Target { checkout: &root, change: "c" }, runner),
            }),
        )]);
        admission::plan(&targets, &facts, &graphs, &[], &sample(1, now_ms()))
    };
    assert_eq!(withheld.admitted(), 0, "no leaf is admitted while the startup reconcile is pending");
    assert_eq!(
        withheld.targets[0].refusal.as_ref().map(|refusal| refusal.kind.as_str()),
        Some(admission::KIND_STARTUP),
        "the refusal names the reconcile"
    );
    assert!(
        withheld.targets[0].refusal.as_ref().unwrap().message.contains("startup reconcile"),
        "{}",
        withheld.targets[0].refusal.as_ref().unwrap().message
    );

    // On-demand admission after reconcile: admission resumes and sees the classified record.
    let graphs = BTreeMap::from([(
        "c".to_string(),
        graph::read(&graph::Target { checkout: &root, change: "c" }, runner).map(|leaves| graph::GraphFacts {
            leaves,
            accepted: graph::accepted(&graph::Target { checkout: &root, change: "c" }, runner),
        }),
    )]);
    let plan = {
        let st = core.lock();
        let now = now_ms();
        let facts = Facts::gather(
            &st,
            core.startup_reconciled(),
            now,
            BTreeMap::new(),
            &crate::orchestration::authority::AuthorityStore::new(),
        );
        admission::plan(&targets, &facts, &graphs, &[], &sample(facts.live_run_terminals(), now))
    };
    assert!(plan.targets[0].refusal.is_none(), "admission resumes after the reconcile: {:?}", plan.targets[0].refusal);
    assert_eq!(plan.admitted(), 1, "the ready leaf is admitted on the first pass after startup");
    assert!(
        plan.runs.iter().any(|live| live.run_id == seeded.run_id && live.state == NodeState::Waiting),
        "the pass saw the run the startup reconcile classified"
    );
    drop(core);
    remove_root(&root);
}

/// R1: slow orchestration subprocesses run off `Core.state` on the single-threaded
/// Tokio runtime and never stall plain terminal state operations.
#[tokio::test]
async fn slow_subprocess_does_not_block_plain_terminal() {
    let (core, root) = test_core();
    let slow = tokio::spawn(async {
        let mut cmd = tokio::process::Command::new("sleep");
        cmd.arg("2").kill_on_drop(true);
        let _ = cmd.output().await;
    });
    tokio::task::yield_now().await;
    let started = std::time::Instant::now();
    {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
    }
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "plain terminal operation stalled behind slow subprocess: {:?}",
        started.elapsed()
    );
    slow.abort();
    let _ = slow.await;
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_failure_withholds_reconcile_gate() {
    use crate::orchestration::audit::Audit;
    use crate::orchestration::barrier::Barrier;

    let root = std::env::temp_dir().join(format!("hc-startup-fail-{}", platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let orch = paths.state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch).unwrap();
    let audit = Audit::new(&orch);
    std::fs::write(audit.path(), b"{\"event\":\"barrier_cleared\"").unwrap();

    let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    assert!(!core.startup_reconciled(), "torn audit log withholds startup_reconciled");
    assert!(Barrier::new(&orch).is_set(), "barrier raised at startup");
    let st = core.lock();
    assert!(
        st.orchestration.startup_error().is_some_and(|e| e.contains(crate::orchestration::audit::FILE)),
        "startup_error retained: {:?}",
        st.orchestration.startup_error()
    );
    drop(st);
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn startup_reconcile_pending_dominates_graph_and_delegate_errors() {
    use crate::orchestration::audit::Audit;
    let root = std::env::temp_dir().join(format!("hc-startup-dom-{}", platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let orch = paths.state.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch).unwrap();
    std::fs::write(Audit::new(&orch).path(), b"{\"event\":\"barrier_cleared\"").unwrap();

    let mut core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
    let tok = "11".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest = Some(crate::orchestration::identity::digest(&tok).unwrap());
    assert!(!core.startup_reconciled());
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let graph_err = crate::api::dispatch(
        &call,
        "graph.list",
        serde_json::json!({"checkout": root.to_string_lossy(), "change": "missing-change"}),
    )
    .await
    .unwrap_err();
    assert_eq!(graph_err.kind, "startup_reconcile_pending");
    assert!(graph_err.message.contains("recovery-audit.jsonl"), "{}", graph_err.message);

    let delegate_err = crate::api::dispatch(
        &call,
        "run.delegate",
        serde_json::json!({
            "checkout": root.to_string_lossy(),
            "change": "missing-change",
            "leaf_id": "1.1",
            "program": ["true"],
            "coordinator_token": tok
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(delegate_err.kind, "startup_reconcile_pending");
    assert!(delegate_err.message.contains("recovery-audit.jsonl"), "{}", delegate_err.message);

    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn worktree_root_unconfigured_refuses_orchestration_only() {
    let (mut core, root) = test_core();
    let tok = "22".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest = Some(crate::orchestration::identity::digest(&tok).unwrap());
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    if std::env::var_os("TORCHO_WORKTREE_ROOT").is_none() {
        let ws_err = crate::api::dispatch(
            &call,
            "workspace.create",
            serde_json::json!({
                "checkout": root.to_string_lossy(),
                "name": "w1",
                "branch": "b1",
                "base": "HEAD",
                "coordinator_token": tok
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(ws_err.kind, "worktree_root_unconfigured");

        let del_err = crate::api::dispatch(
            &call,
            "run.delegate",
            serde_json::json!({
                "checkout": root.to_string_lossy(),
                "change": "c1",
                "leaf_id": "1.1",
                "program": ["true"],
                "coordinator_token": tok
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(del_err.kind, "worktree_root_unconfigured");
    }
    let status = crate::api::dispatch(&call, "server.status", serde_json::json!({})).await;
    assert!(status.is_ok(), "plain server RPCs remain unaffected");
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn run_list_exposes_pending_handover_and_filters_with_handover_flag() {
    let (core, root) = test_core();
    let ws_id = "0123456789abcdef01234568".to_string();
    let ws_dir = root.join("ws");
    std::fs::create_dir_all(&ws_dir).expect("ws dir");
    {
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert(
            ws_id.clone(),
            crate::orchestration::types::WorkspaceRecord {
                workspace_id: ws_id.clone(),
                generation: 1,
                repo_id: "repo1".into(),
                path: ws_dir.to_string_lossy().into_owned(),
                branch: "torcho/handover".into(),
                created_ms: 1000,
                common_dir: "/repo/.git".into(),
                name: "run-handover".into(),
            },
        );
        let mut orphaned =
            crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Cancelled);
        orphaned.run_id = "0123456789abcdef01234510".into();
        orphaned.outcome = Some(crate::orchestration::run::Outcome::Orphaned);
        orphaned.workspace_id = Some(ws_id.clone());
        orphaned.parent_terminal = Some("t1".into());
        orphaned.parent_exited_ms = Some(1500);
        orphaned.handover = Some(crate::orchestration::run::Handover {
            reason: "orphaned".into(),
            recorded_ms: 1600,
            workspace_path: Some(ws_dir.to_string_lossy().into_owned()),
            branch: Some("torcho/handover".into()),
            superseded_by_run_id: None,
        });
        let mut normal = crate::orchestration::run::sample_record(crate::orchestration::core_sm::NodeState::Active);
        normal.run_id = "0123456789abcdef01234511".into();
        normal.terminal = Some("t9".into());
        normal.workspace_id = None;
        orphaned.node_uuid = "node-orphaned".into();
        orphaned.agent_uuid = "agent-orphaned".into();
        normal.node_uuid = "node-normal".into();
        normal.agent_uuid = "agent-normal".into();
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            orphaned,
            crate::orchestration::core_sm::NodeState::Cancelled,
        );
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            normal,
            crate::orchestration::core_sm::NodeState::Active,
        );
    }

    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let all = crate::api::dispatch(&call, "run.list", serde_json::json!({})).await.expect("run.list");
    assert_eq!(all["runs"].as_array().map(Vec::len), Some(2));
    assert_eq!(all["pending_handover"].as_array().map(Vec::len), Some(1));
    assert_eq!(all["pending_handover"][0]["run_id"], "0123456789abcdef01234510");
    assert_eq!(all["pending_handover"][0]["handover"]["reason"], "orphaned");
    assert_eq!(all["pending_handover"][0]["handover"]["branch"], "torcho/handover");

    let only_handover =
        crate::api::dispatch(&call, "run.list", serde_json::json!({"handover": true})).await.expect("handover list");
    assert_eq!(only_handover["runs"].as_array().map(Vec::len), Some(1));
    assert_eq!(only_handover["runs"][0]["run_id"], "0123456789abcdef01234510");

    let status = crate::api::dispatch(&call, "server.status", serde_json::json!({})).await.expect("status");
    assert_eq!(status["torcho_pending_handover"], 1);

    drop(core);
    remove_root(&root);
}

/// The handoff exit observation is wired into `Core::record_finish`: a source
/// terminal finish advances Requested -> SourceExited -> Released in core state.

#[path = "tests_orchestration_handoff.rs"]
mod tests_orchestration_handoff;
