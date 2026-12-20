use super::*;
use crate::orchestration::run::{Outcome, sample_record, with_lock};
use crate::terminals::{NewTerminal, Registry};

fn scratch() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-recover-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

fn workspaces_at(path: &std::path::Path) -> workspace::Table {
    let mut table = workspace::Table::default();
    table.workspaces.insert(
        "0123456789abcdef01234568".into(),
        crate::orchestration::types::WorkspaceRecord {
            workspace_id: "0123456789abcdef01234568".into(),
            generation: 1,
            repo_id: "0123456789abcdef01234569".into(),
            path: path.to_string_lossy().into_owned(),
            branch: "topic/alpha".into(),
            created_ms: 1000,
            common_dir: "/repo/.git".into(),
            name: "alpha".into(),
        },
    );
    table
}

fn parent_and_child() -> (Registry, u32, u32) {
    let mut reg = Registry::default();
    let parent = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("parent");
    let child = reg
        .create(
            NewTerminal {
                argv: vec!["true".into()],
                cwd: "/".into(),
                parent: Some(reg.terminals[&parent].address.clone()),
                die_with_parent: true,
                ..Default::default()
            },
            1000,
        )
        .expect("child");
    {
        let t = reg.terminals.get_mut(&child).expect("child record");
        t.pid = Some(43);
        t.program_started_ms = Some(1500);
    }
    (reg, parent, child)
}

fn live_terminal(reg: &mut Registry) -> u32 {
    let id = reg
        .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
        .expect("live");
    {
        let t = reg.terminals.get_mut(&id).expect("record");
        t.pid = Some(44);
        t.program_started_ms = Some(1500);
    }
    id
}

#[test]
fn recover_is_idempotent_and_classified() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);

    let (mut reg, parent, child) = parent_and_child();
    let live = live_terminal(&mut reg);
    let orphan_address = reg.terminals[&child].address.clone();
    let live_address = reg.terminals[&live].address.clone();
    reg.finish(parent, Some(0), None, "exited", 2000);
    reg.finish(child, Some(137), None, "killed", 2500);

    let mut intact = sample_record(State::Executing);
    intact.run_id = "0123456789abcdef01234560".into();
    intact.terminal = Some(live_address);
    let mut orphaned = sample_record(State::Executing);
    orphaned.run_id = "0123456789abcdef01234561".into();
    orphaned.terminal = Some(orphan_address);
    let mut unknown = sample_record(State::Executing);
    unknown.run_id = "0123456789abcdef01234562".into();
    unknown.terminal = Some("t99".into());
    let mut missing = sample_record(State::Executing);
    missing.run_id = "0123456789abcdef01234563".into();
    missing.terminal = Some("t98".into());
    missing.workspace_id = None;

    let mut runs = Table::default();
    for record in [intact, orphaned, unknown, missing] {
        runs.put(record).expect("record");
    }
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
    let mut leases = crate::orchestration::leases::Table::default();

    let first = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile runs");
    assert_eq!(first.verdicts.len(), 4, "every loaded run is classified");
    assert_eq!(count(&first, Class::Intact), 1);
    assert_eq!(count(&first, Class::Orphaned), 1);
    assert_eq!(count(&first, Class::Unknown), 1);
    assert_eq!(count(&first, Class::Missing), 1);
    let closed = runs.get("0123456789abcdef01234561", 1).expect("orphaned record");
    assert_eq!(closed.state, State::Terminated, "an orphaned run ends Terminated");
    assert_eq!(closed.outcome, Some(Outcome::Orphaned));
    assert!(closed.last_edge_was_a_skip(), "the abandon is recorded as a skip");
    assert_eq!(runs.get("0123456789abcdef01234560", 1).expect("intact").state, State::Executing);
    assert_eq!(runs.get("0123456789abcdef01234563", 1).expect("missing").outcome, Some(Outcome::Missing));

    let before = serde_json::to_vec(&runs.snapshot()).expect("serializes");
    let second = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile runs again");
    assert!(!second.changed, "the second pass changes nothing");
    assert!(second.verdicts.iter().all(|v| !v.changed), "{second:?}");
    assert_eq!(serde_json::to_vec(&runs.snapshot()).expect("serializes"), before, "records are byte-identical");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn restart_parks_an_unfinished_chain_without_advancing_or_replaying() {
    use crate::orchestration::run::verdict::AcceptanceOutcome;
    use crate::orchestration::run::{ChainStep, ClaimSnapshot, Evidence, StepState, TaskChain, TaskRef};
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);
    let mut reg = Registry::default();
    let live = live_terminal(&mut reg);
    let live_address = reg.terminals[&live].address.clone();
    let mut record = sample_record(State::Executing);
    record.workspace_id = Some("0123456789abcdef01234568".into());
    record.terminal = Some(live_address);
    let claim = ClaimSnapshot {
        scope: crate::orchestration::run::ClaimScope::Proven,
        files: vec!["a.txt".into()],
        resources: Vec::new(),
        position: None,
    };
    let step_one = ChainStep {
        task: TaskRef::direct("one", None),
        claim: claim.clone(),
        acceptance: vec!["true".into()],
        prompt: "do one".into(),
        state: StepState::Verified,
        evidence: Evidence {
            recorded: true,
            commit: Some("1111111111111111111111111111111111111111".into()),
            recorded_ms: Some(1200),
        },
        outcomes: vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }],
        prompt_sent_ms: Some(1100),
        final_text: "FINAL-1".into(),
    };
    let step_two = ChainStep {
        task: TaskRef::direct("two", None),
        claim,
        acceptance: vec!["true".into()],
        prompt: "do two".into(),
        state: StepState::Active,
        evidence: Evidence::default(),
        outcomes: Vec::new(),
        prompt_sent_ms: Some(1300),
        final_text: String::new(),
    };
    record.chain = Some(TaskChain {
        steps: vec![step_one, step_two],
        current: 1,
        completed_ms: None,
        workspace_path: Some(worktree.to_string_lossy().into_owned()),
        branch: Some("topic/alpha".into()),
    });
    let mut runs = Table::default();
    runs.put(record.clone()).expect("stored");
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let mut leases = crate::orchestration::leases::Table::default();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
    let report = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile");
    assert_eq!(count(&report, Class::Intact), 1);
    let got = runs.get(&record.run_id, 1).expect("chain record");
    assert_eq!(got.state, State::NeedsAuthority);
    assert_eq!(got.parked_from, Some(State::Executing));
    assert_eq!(got.chain_verified_count(), 1, "verified evidence survives restart");
    assert!(got.chain.as_ref().expect("chain").steps[0].evidence.recorded);
    assert!(!got.chain.as_ref().expect("chain").steps[1].evidence.recorded);
    assert!(got.park_reason.as_ref().expect("park").detail.contains("chain_restart"), "{got:?}");
    assert_eq!(got.chain.as_ref().expect("chain").current, 1, "no step advance on restart");
    assert_eq!(got.chain.as_ref().expect("chain").completed_ms, None);
    std::fs::remove_dir_all(dir).expect("clean up");
}

fn remote_run(address: &str) -> Run {
    let mut record = sample_record(State::Executing);
    record.machine = Some("rohan".into());
    record.terminal = Some(address.into());
    record
}

#[test]
fn a_line_settles_before_its_runs_are_judged() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);
    let mut reg = Registry::default();
    let live = live_terminal(&mut reg);
    let address = reg.terminals[&live].address.clone();
    let terminals = reg.terminals.clone();

    let cases = [
        (Line::Connected, Class::Intact, false),
        (Line::Failed, Class::Unknown, true),
        (Line::NotYetKnown, Class::Deferred, false),
    ];
    for (state, expected, parked) in cases {
        let mut runs = Table::default();
        let record = remote_run(&address);
        runs.put(record.clone()).expect("record");
        let mut leases = crate::orchestration::leases::Table::default();
        let mut lines = BTreeMap::new();
        lines.insert("rohan".to_string(), state);
        let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
        let report = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile runs");
        assert_eq!(count(&report, expected), 1, "{state:?} classifies as {expected:?}");
        let after = runs.get(&record.run_id, 1).expect("record").clone();
        if parked {
            assert_eq!(after.state, State::NeedsAuthority, "a failed line parks the run");
            let park = after.park_reason.as_ref().expect("named");
            assert_eq!(park.cause, ParkCause::LineDisconnected);
            assert!(park.detail.contains("rohan"), "the diagnostic names the machine: {}", park.detail);
        } else if expected == Class::Deferred {
            assert_eq!(after, record, "a line that has not settled leaves the record untouched");
            assert!(!report.changed, "nothing is written for a deferred run");
            assert!(
                report.verdicts[0].action.contains("not yet known"),
                "the verdict says why it waits: {}",
                report.verdicts[0].action
            );
        } else {
            assert_eq!(after.state, State::Executing, "an intact run keeps its chain state");
        }
    }

    let mut runs = Table::default();
    let record = remote_run(&address);
    runs.put(record.clone()).expect("record");
    let mut leases = crate::orchestration::leases::Table::default();
    let unknown = BTreeMap::new();
    let waiting = Facts { terminals: &terminals, workspaces: &workspaces, lines: &unknown, now_ms: 4000 };
    let first = with_lock(|| reconcile(&mut runs, &mut leases, &waiting, &store)).expect("boot pass");
    assert_eq!(count(&first, Class::Deferred), 1, "a machine with no line at all has not settled either");
    assert_eq!(runs.get(&record.run_id, 1).expect("record"), &record);

    let mut lines = BTreeMap::new();
    lines.insert("rohan".to_string(), Line::Connected);
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 5000 };
    let settled = with_lock(|| reconcile_machine(&mut runs, &mut leases, &facts, &store, "rohan"))
        .expect("line settle re-runs the pass");
    assert_eq!(count(&settled, Class::Intact), 1, "the run is classified once the line connects");
    assert_eq!(runs.get(&record.run_id, 1).expect("record").state, State::Executing);
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn recovery_is_never_verification() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);
    let mut reg = Registry::default();
    let live = live_terminal(&mut reg);
    let address = reg.terminals[&live].address.clone();
    let mut record = sample_record(State::Settled);
    record.terminal = Some(address);
    let mut runs = Table::default();
    runs.put(record.clone()).expect("settled record");
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
    let mut leases = crate::orchestration::leases::Table::default();
    let report = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile runs");
    assert!(report.verdicts.iter().all(|v| v.class == Class::Intact));
    let after = runs.get(&record.run_id, 1).expect("record stands");
    assert_eq!(after.state, State::Settled, "recovery never advances a run");
    assert!(!after.evidence.recorded, "no evidence is written");
    assert_eq!(after.evidence.commit, None);
    assert_eq!(after.last_exit, record.last_exit, "no exit fact is fabricated");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn a_kept_workspace_with_an_unreleased_lease_stays_parked() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    store.barrier.raise("directory flush failed").expect("raise barrier");
    let workspaces = workspaces_at(&worktree);

    let (mut reg, parent, child) = parent_and_child();
    let address = reg.terminals[&child].address.clone();
    reg.finish(parent, Some(0), None, "exited", 2000);
    reg.finish(child, Some(137), None, "killed", 2500);

    let mut record = sample_record(State::Executing);
    record.terminal = Some(address.clone());
    record.lease_id = Some("0123456789abcdef01234567".into());
    let mut runs = Table::default();
    runs.put(record.clone()).expect("record");
    let mut leases = crate::orchestration::leases::Table::default();
    leases.leases.insert(
        "0123456789abcdef01234567".into(),
        crate::orchestration::types::LeaseRecord {
            lease_id: "0123456789abcdef01234567".into(),
            generation: 1,
            capability_digest: "00".repeat(32),
            workspace_id: "0123456789abcdef01234568".into(),
            path: worktree.to_string_lossy().into_owned(),
            terminal: address,
            pid: 43,
            started_ms: 1000,
            mode: crate::orchestration::types::LeaseMode::Write,
            created_ms: 1000,
            expires_ms: 9000,
            verification: crate::orchestration::types::Verification::Stale,
            blocked: None,
        },
    );
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };

    with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile runs");
    let after = runs.get(&record.run_id, 1).expect("record");
    assert_ne!(after.state, State::Terminated, "a kept workspace with an unreleased lease never reaches Terminated");
    assert_eq!(after.state, State::Blocked);
    let park = after.park_reason.as_ref().expect("named");
    assert_eq!(park.cause, ParkCause::OrphanedObserved);
    assert!(park.detail.contains("orphaned_observed"), "{}", park.detail);
    let verdict = &serde_json::to_value(&after.history).expect("serializes")[0];
    assert!(verdict["event"].as_str().is_some());
    assert!(
        store.barrier.is_set(),
        "the audited release raised the barrier, which is the durable signal that the delete may have run"
    );

    let action = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("second pass");
    let orphan = action.verdicts.iter().find(|v| v.class == Class::Orphaned).expect("classified");
    assert!(
        orphan.action.contains("audited release"),
        "the diagnostic names the audited release as the blocker: {}",
        orphan.action
    );
    assert_eq!(
        runs.get(&record.run_id, 1).expect("record").state,
        State::Blocked,
        "the barrier keeps it parked until a person inspects the audit log"
    );
    assert!(!orphan.changed, "a stuck orphan is not rewritten on every pass");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn pruned_parent_still_classifies_orphaned() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);

    let (mut reg, parent, child) = parent_and_child();
    let parent_address = reg.terminals[&parent].address.clone();
    let child_address = reg.terminals[&child].address.clone();
    reg.finish(parent, Some(0), None, "exited", 2000);
    reg.finish(child, Some(143), None, "killed", 2500);
    // Simulate Core::prune removing the finished parent terminal from terminals.json.
    reg.terminals.remove(&parent);

    let mut orphaned = sample_record(State::Executing);
    orphaned.run_id = "0123456789abcdef01234570".into();
    orphaned.terminal = Some(child_address);
    orphaned.parent_terminal = Some(parent_address);
    let mut runs = Table::default();
    runs.put(orphaned.clone()).expect("record");
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
    let mut leases = crate::orchestration::leases::Table::default();

    let report = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile");
    assert_eq!(count(&report, Class::Orphaned), 1, "pruned local parent still classifies child as orphaned");
    let closed = runs.get(&orphaned.run_id, 1).expect("closed");
    assert_eq!(closed.state, State::Terminated);
    assert_eq!(closed.outcome, Some(Outcome::Orphaned));
    assert_eq!(closed.handover.as_ref().expect("handover").reason, "orphaned");
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn settled_child_after_parent_exit_stays_intact_with_handover() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let store = Store::new(&dir);
    let workspaces = workspaces_at(&worktree);

    let (mut reg, parent, child) = parent_and_child();
    let parent_address = reg.terminals[&parent].address.clone();
    let child_address = reg.terminals[&child].address.clone();
    reg.finish(child, Some(0), None, "exited", 2000);
    reg.finish(parent, Some(0), None, "exited", 2500);
    reg.terminals.remove(&parent);

    let mut settled = sample_record(State::Settled);
    settled.run_id = "0123456789abcdef01234571".into();
    settled.terminal = Some(child_address);
    settled.parent_terminal = Some(parent_address);
    let mut runs = Table::default();
    runs.put(settled.clone()).expect("record");
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
    let mut leases = crate::orchestration::leases::Table::default();

    let report = with_lock(|| reconcile(&mut runs, &mut leases, &facts, &store)).expect("reconcile");
    assert_eq!(count(&report, Class::Intact), 1, "pre-exit Settled child stays Intact");
    let after = runs.get(&settled.run_id, 1).expect("record");
    assert_eq!(after.state, State::Settled, "completed work is not abandoned");
    assert!(after.parent_exited_ms.is_some());
    assert_eq!(after.handover.as_ref().expect("handover").reason, "parent_exited_unreaped");
    std::fs::remove_dir_all(dir).expect("clean up");
}
