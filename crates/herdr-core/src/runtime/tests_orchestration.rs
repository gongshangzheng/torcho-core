use super::tests::{remove_root, test_core};
use super::*;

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
        NodeState::Active,
        "recovery marks and names; it never verifies"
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
        plan.runs.iter().any(|live| live.run_id == seeded.run_id && live.state == NodeState::Active),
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
#[test]
fn a_finish_releases_a_handoff_source_after_observed_exit() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::core_sm::{
        AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState, QueueEntry, QueueReservation,
    };
    use crate::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
    use crate::orchestration::sandbox::EnforcementState;
    let (core, root) = test_core();
    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 250 } else { 500 }),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
    let id = {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&id).unwrap().pid = Some(41);
        let address = st.reg.terminals[&id].address.clone();
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: "n".into(),
                handle: "node-1".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 3,
                queue_reservation: Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() }),
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration
            .core
            .insert_agent(AgentRow {
                agent_uuid: "source".into(),
                handle: "source-1".into(),
                display_name: "source".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: Some("wt".into()),
                node_queue: vec![QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 3 }],
                inbox: vec![],
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: Some(address),
                session: None,
            })
            .unwrap();
        st.orchestration.core.state_mut().worktree_bindings.insert("wt".into(), "source".into());
        st.orchestration
            .core
            .tx_handoff_request_with_target(
                HandoffAuditRecord {
                    request: HandoffRequest {
                        handoff_id: "h".into(),
                        source_agent_uuid: Some("source".into()),
                        target_agent_uuid: "target".into(),
                        node_uuid: Some("n".into()),
                        worktree_uuid: Some("wt".into()),
                        expected_revision: Some(0),
                        summary: "summary".into(),
                        next_steps: "next".into(),
                        reason: "429".into(),
                        mode: crate::orchestration::handoff::HandoffMode::FullSession,
                        source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
                        target_cwd: None,
                        source_session: crate::orchestration::role_adapters::SessionRef {
                            agent: "codex".into(),
                            native_session_id: "sess-1".into(),
                            provider: "openai".into(),
                            model: "gpt-5".into(),
                            account_home: "/home/pi".into(),
                        },
                    },
                    mode: crate::orchestration::handoff::HandoffMode::FullSession,
                    source_session: crate::orchestration::role_adapters::SessionRef {
                        agent: "codex".into(),
                        native_session_id: "sess-1".into(),
                        provider: "openai".into(),
                        model: "gpt-5".into(),
                        account_home: "/home/pi".into(),
                    },
                    group_uuid: None,
                    references: vec![],
                    source_grant_id: Some("source-grant".into()),
                    target_grant_id: Some("target-grant".into()),
                    phase: HandoffPhase::Requested,
                    actual_revision: None,
                    result: None,
                },
                Some(HandoffTargetSpec {
                    agent: "codex".into(),
                    model: Some("gpt-5".into()),
                    provider: None,
                    account_home: None,
                    args: vec![],
                }),
                Some(HandoffTargetInit {
                    role_token: "worker".into(),
                    display_name: None,
                    parent_agent_uuid: None,
                    state: AgentState::Ready,
                    window_mode: AgentWindowMode::Visible,
                }),
                &authority,
                1,
            )
            .unwrap();
        st.orchestration.save_core_state().unwrap();
        id
    };
    {
        let mut st = core.lock();
        core.record_finish(&mut st, id, Exit { code: Some(0), signal: None }, "exited");
        let transaction = &st.orchestration.core.state().handoffs["h"];
        assert_eq!(transaction.record.phase, HandoffPhase::Released);
        assert_eq!(st.orchestration.core.state().agents["source"].state, AgentState::Retired);
        assert_eq!(st.orchestration.core.state().nodes["n"].state, NodeState::Ready);
        assert!(!st.orchestration.core.state().worktree_bindings.contains_key("wt"));
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let reloaded = crate::orchestration::core_store::CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.state().handoffs["h"].record.phase, HandoffPhase::Released);
    assert_eq!(reloaded.state().handoff_audit.len(), 3);
    drop(core);
    remove_root(&root);
}

#[test]
fn startup_reconciles_unknown_batch_launches_from_reserved_terminals() {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchItemState, BatchScopeKey,
        BatchStatus, BatchTaskIdentity,
    };
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::{AdmissionTx, DispatchStartTx};
    use crate::orchestration::run::sample_record;
    use crate::orchestration::sandbox::EnforcementState;
    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-recover");
    let live_id;
    let live_unbound_id;
    let unknown_id;
    {
        let mut st = core.lock();
        live_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&live_id).unwrap().pid = Some(4242);
        live_unbound_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
        st.reg.terminals.get_mut(&live_unbound_id).unwrap().pid = Some(4243);
        unknown_id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .unwrap();
    }
    let live_address = crate::terminals::address(live_id);
    let live_unbound_address = crate::terminals::address(live_unbound_id);
    let unknown_address = crate::terminals::address(unknown_id);
    let absent_address = crate::terminals::address(900);
    let items = [
        ("task-live", "n-live", "a-live", "wt-live", "adm-live"),
        ("task-live-unbound", "n-live-unbound", "a-live-unbound", "wt-live-unbound", "adm-live-unbound"),
        ("task-absent", "n-absent", "a-absent", "wt-absent", "adm-absent"),
        ("task-unknown", "n-unknown", "a-unknown", "wt-unknown", "adm-unknown"),
    ];
    {
        let mut st = core.lock();
        for (_, node_uuid, agent_uuid, worktree_uuid, _) in items {
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: node_uuid.into(),
                    handle: format!("node-{node_uuid}"),
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: Default::default(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .unwrap();
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: agent_uuid.into(),
                    handle: format!("worker-{agent_uuid}"),
                    display_name: agent_uuid.into(),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: None,
                    worktree_uuid: Some(worktree_uuid.into()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: None,
                })
                .unwrap();
        }
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-recover".into(),
                scope: scope.clone(),
                repo_id: "repo-1".into(),
                changes: vec![],
                defaults: BatchDefaults::default(),
                items: items
                    .iter()
                    .map(|(task, node_uuid, agent_uuid, worktree_uuid, _)| BatchCommitItem {
                        task: Some(BatchTaskIdentity::Direct { task_key: (*task).into() }),
                        overrides: BatchItemOverride {
                            worktree_uuid: Some((*worktree_uuid).into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: Default::default(),
                        node_uuid: Some((*node_uuid).into()),
                        agent_uuid: Some((*agent_uuid).into()),
                        worktree_uuid: None,
                        attempt: Some(1),
                    })
                    .collect(),
                source_sha256: Default::default(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        for (i, (_task, node_uuid, agent_uuid, worktree_uuid, admission_id)) in items.iter().enumerate() {
            let admission = st
                .orchestration
                .core
                .tx_admission(AdmissionTx {
                    node_uuid: (*node_uuid).into(),
                    expected_node_revision: 0,
                    agent_uuid: (*agent_uuid).into(),
                    expected_agent_revision: 0,
                    admission_id: (*admission_id).into(),
                    worktree_uuid: Some((*worktree_uuid).into()),
                })
                .unwrap();
            let start = st
                .orchestration
                .core
                .tx_dispatch_start(DispatchStartTx {
                    node_uuid: (*node_uuid).into(),
                    expected_node_revision: admission.node_revision,
                    agent_uuid: (*agent_uuid).into(),
                    expected_agent_revision: admission.agent_revision,
                    admission_id: (*admission_id).into(),
                })
                .unwrap();
            let address = match i {
                0 => live_address.as_str(),
                1 => live_unbound_address.as_str(),
                2 => absent_address.as_str(),
                _ => unknown_address.as_str(),
            };
            st.orchestration
                .core
                .tx_batch_launch_intent(&scope, node_uuid, Some(agent_uuid), start.attempt, address, 1001)
                .unwrap();
            if *node_uuid == "n-live" {
                let mut run = sample_record(NodeState::Active);
                run.node_uuid = (*node_uuid).into();
                run.agent_uuid = (*agent_uuid).into();
                run.workspace_id = None;
                run.terminal = None;
                crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
            }
        }
    }
    core.reconcile_batch_launches_at_startup();
    {
        let st = core.lock();
        let record = st.orchestration.core.state().batches.get(&scope).unwrap();
        let item = |task: &str| {
            record
                .items
                .iter()
                .find(|item| item.task == Some(BatchTaskIdentity::Direct { task_key: task.into() }))
                .unwrap()
        };
        assert_eq!(item("task-live").state, BatchItemState::Started);
        assert_eq!(item("task-live").reserved_terminal_id.as_deref(), Some(live_address.as_str()));
        assert_eq!(item("task-live-unbound").state, BatchItemState::Unknown);
        assert_eq!(item("task-live-unbound").reserved_terminal_id.as_deref(), Some(live_unbound_address.as_str()));
        assert!(
            item("task-live-unbound")
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("terminal launch binding failed")),
            "{:?}",
            item("task-live-unbound").reason
        );
        assert_eq!(item("task-absent").state, BatchItemState::Failed);
        assert_eq!(item("task-absent").reserved_terminal_id.as_deref(), Some(absent_address.as_str()));
        assert_eq!(item("task-unknown").state, BatchItemState::Unknown);
        assert_eq!(item("task-unknown").reserved_terminal_id.as_deref(), Some(unknown_address.as_str()));
        assert_eq!(record.status, BatchStatus::Partial);

        let state = st.orchestration.core.state();
        assert_eq!(state.agents["a-live"].terminal_address.as_deref(), Some(live_address.as_str()));
        assert_eq!(state.nodes["n-live"].state, NodeState::Active);
        assert_eq!(state.worktree_bindings.get("wt-live").map(String::as_str), Some("a-live"));
        assert!(state.agents["a-live-unbound"].terminal_address.is_none());
        assert_eq!(state.nodes["n-live-unbound"].state, NodeState::Active);
        assert!(state.nodes["n-live-unbound"].queue_reservation.is_some());

        assert_eq!(state.nodes["n-absent"].state, NodeState::Ready);
        assert!(state.nodes["n-absent"].queue_reservation.is_none());
        assert_eq!(state.agents["a-absent"].state, AgentState::Idle);
        assert!(state.agents["a-absent"].node_queue.is_empty());
        assert!(state.agents["a-absent"].worktree_uuid.is_none());
        assert!(!state.worktree_bindings.contains_key("wt-absent"));

        assert_eq!(state.nodes["n-unknown"].state, NodeState::Active);
        assert!(state.nodes["n-unknown"].queue_reservation.is_some());
        assert_eq!(state.agents["a-unknown"].state, AgentState::Active);
        assert_eq!(state.worktree_bindings.get("wt-unknown").map(String::as_str), Some("a-unknown"));
        assert!(state.agents["a-unknown"].terminal_address.is_none());
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let reloaded = crate::orchestration::core_store::CoreStore::load(&dir).unwrap();
    let persisted = reloaded.state().batches.get(&scope).unwrap();
    let persisted_state = |task: &str| {
        persisted
            .items
            .iter()
            .find(|item| item.task == Some(BatchTaskIdentity::Direct { task_key: task.into() }))
            .unwrap()
            .state
    };
    assert_eq!(persisted_state("task-live"), BatchItemState::Started);
    assert_eq!(persisted_state("task-live-unbound"), BatchItemState::Unknown);
    assert_eq!(persisted_state("task-absent"), BatchItemState::Failed);
    assert_eq!(persisted_state("task-unknown"), BatchItemState::Unknown);
    drop(core);
    remove_root(&root);
}

#[tokio::test]
async fn run_kill_cancels_the_node_through_core_sm_and_reloads_cleanly() {
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
    use crate::orchestration::core_store::CoreStore;
    use crate::orchestration::run::sample_record;
    use crate::orchestration::sandbox::EnforcementState;
    use serde_json::json;

    let (mut core, root) = test_core();
    let token = "11".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let run_id = "0123456789abcdef01234567".to_string();
    let node_uuid = "node-0123456789abcdef01234567".to_string();
    let agent_uuid = "agent-0123456789abcdef01234567".to_string();
    {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        st.reg.finish(id, Some(0), None, "exited", now_ms());
        let address = st.reg.terminals[&id].address.clone();
        let mut run = sample_record(NodeState::Active);
        run.run_id = run_id.clone();
        run.node_uuid = node_uuid.clone();
        run.agent_uuid = agent_uuid.clone();
        run.terminal = Some(address);
        run.workspace_id = None;
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        st.orchestration.core.state_mut().agents.insert(
            agent_uuid.clone(),
            AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle: "worker".into(),
                display_name: "worker".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            },
        );
        st.orchestration.core.state_mut().nodes.insert(
            node_uuid.clone(),
            NodeRow {
                node_uuid: node_uuid.clone(),
                handle: "worker".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            },
        );
    }
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let tree = json!({
        "tree_id": "triage",
        "root_id": "q1",
        "max_depth": 2,
        "timeout_action": "escalate",
        "questions": {
            "q1": {
                "id": "q1",
                "prompt": "Proceed?",
                "options": {
                    "go-on": {"kind": "leaf", "action": "continue"},
                    "stop-now": {"kind": "leaf", "action": "escalate"}
                }
            }
        }
    });
    crate::api::dispatch(&call, "decision.tree_put", json!({"tree": tree, "coordinator_token": token}))
        .await
        .expect("decision.tree_put");
    crate::api::dispatch(
        &call,
        "decision.start",
        json!({
            "node_uuid": node_uuid.clone(),
            "tree_id": "triage",
            "wait_owner": "human:owner",
            "coordinator_token": token
        }),
    )
    .await
    .expect("decision.start");
    {
        let st = core.lock();
        let node = &st.orchestration.core.state().nodes[&node_uuid];
        assert_eq!(node.state, NodeState::Waiting);
        assert!(node.wait.is_some());
        assert!(node.decision_cursor.is_some());
    }
    let killed = crate::api::dispatch(
        &call,
        "run.kill",
        json!({"run_id": run_id.clone(), "attempt": 1, "coordinator_token": token}),
    )
    .await
    .expect("run.kill");
    assert_eq!(killed["state"], "cancelled", "{killed}");
    {
        let st = core.lock();
        let node = &st.orchestration.core.state().nodes[&node_uuid];
        assert_eq!(node.state, NodeState::Cancelled);
        assert!(node.wait.is_none(), "Cancel clears wait");
        assert!(node.decision_cursor.is_none(), "Cancel clears the decision cursor");
    }
    drop(core);
    let dir = root.join("state").join(crate::orchestration::DIR);
    let reloaded = CoreStore::load(&dir).expect("reload must not report recovery_required");
    let persisted = &reloaded.state().nodes[&node_uuid];
    assert_eq!(persisted.state, NodeState::Cancelled);
    assert!(persisted.wait.is_none());
    assert!(persisted.decision_cursor.is_none());
    remove_root(&root);
}

#[tokio::test]
async fn workspace_preflight_reads_authoritative_agents_leases_and_retention_intents_from_core() {
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::types::WorkspaceRecord;
    use serde_json::json;

    let (mut core, root) = test_core();
    let token = "44".repeat(32);
    Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let workspace_id = "ws-authoritative";
    {
        let mut st = core.lock();
        let path = root.join("missing-worktree");
        st.orchestration.workspaces.workspaces.insert(
            workspace_id.into(),
            WorkspaceRecord {
                workspace_id: workspace_id.into(),
                generation: 7,
                repo_id: "repo-1".into(),
                path: path.to_string_lossy().into_owned(),
                branch: "feat/x".into(),
                created_ms: 1,
                common_dir: path.join(".git").to_string_lossy().into_owned(),
                name: "ws".into(),
            },
        );
        let agent = |uuid: &str, state: AgentState, worktree: Option<&str>, retention: Option<(&str, &str)>| AgentRow {
            agent_uuid: uuid.into(),
            handle: uuid.into(),
            display_name: uuid.into(),
            revision: 0,
            state,
            parent_agent_uuid: None,
            worktree_uuid: worktree.map(str::to_string),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: retention.map(|(agent, wt)| (agent.to_string(), wt.to_string())),
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        };
        {
            let state = st.orchestration.core.state_mut();
            state
                .agents
                .insert("agent-active".into(), agent("agent-active", AgentState::Active, Some(workspace_id), None));
            state.agents.insert("agent-lease".into(), agent("agent-lease", AgentState::Active, None, None));
            state.agents.insert(
                "agent-retain".into(),
                agent("agent-retain", AgentState::Retired, None, Some(("agent-retain", workspace_id))),
            );
            state.worktree_bindings.insert(workspace_id.into(), "agent-lease".into());
        }
    }
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let report = crate::api::dispatch(
        &call,
        "workspace.preflight",
        json!({"workspace_id": workspace_id, "target": "main", "coordinator_token": token}),
    )
    .await
    .expect("workspace.preflight");
    let occupancy = report["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| item["name"] == "occupancy")
        .expect("occupancy item");
    assert_eq!(occupancy["blocked"], true, "{report}");
    let fact = occupancy["fact"].as_str().expect("fact");
    for holder in ["agent-active", "agent-lease", "agent-retain"] {
        assert!(fact.contains(holder), "occupancy fact names {holder}: {fact}");
    }
    drop(core);
    remove_root(&root);
}
