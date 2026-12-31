use super::*;
use crate::orchestration::run::verdict::AcceptanceOutcome;
use crate::orchestration::run::{
    ChainStep, ClaimScope, ClaimSnapshot, Evidence, Outcome, StepState, TaskChain, TaskRef, sample_record,
};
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
    let barrier = Barrier::new(&dir);
    let workspaces = workspaces_at(&worktree);

    let (mut reg, parent, child) = parent_and_child();
    let live = live_terminal(&mut reg);
    let orphan_address = reg.terminals[&child].address.clone();
    let live_address = reg.terminals[&live].address.clone();
    reg.finish(parent, Some(0), None, "exited", 2000);
    reg.finish(child, Some(137), None, "killed", 2500);

    let mut intact = sample_record(NodeState::Active);
    intact.run_id = "0123456789abcdef01234560".into();
    intact.terminal = Some(live_address);
    let mut orphaned = sample_record(NodeState::Active);
    orphaned.run_id = "0123456789abcdef01234561".into();
    orphaned.terminal = Some(orphan_address);
    let mut unknown = sample_record(NodeState::Active);
    unknown.run_id = "0123456789abcdef01234562".into();
    unknown.terminal = Some("t99".into());
    let mut missing = sample_record(NodeState::Active);
    missing.run_id = "0123456789abcdef01234563".into();
    missing.terminal = Some("t98".into());
    missing.workspace_id = None;

    let mut runs = CoreStore::empty();
    for mut record in [intact, orphaned, unknown, missing] {
        record.node_uuid = format!("node-{}", record.run_id);
        record.agent_uuid = format!("agent-{}", record.run_id);
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
    }
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };

    let first = reconcile(&mut runs, &facts, &barrier).expect("reconcile runs");
    assert_eq!(first.verdicts.len(), 4);
    assert_eq!(count(&first, Class::Intact), 1);
    assert_eq!(count(&first, Class::Orphaned), 1);
    assert_eq!(count(&first, Class::Unknown), 1);
    assert_eq!(count(&first, Class::Missing), 1);

    let closed = runs.get("0123456789abcdef01234561", 1).expect("orphaned");
    assert_eq!(runs.run_state(closed), NodeState::Cancelled);
    assert_eq!(closed.outcome, Some(Outcome::Orphaned));
    assert!(closed.last_edge_was_a_skip());
    assert_eq!(runs.run_state(runs.get("0123456789abcdef01234560", 1).unwrap()), NodeState::Active);
    assert_eq!(runs.run_state(runs.get("0123456789abcdef01234562", 1).unwrap()), NodeState::Waiting);
    let unknown_wait = runs.run_wait(runs.get("0123456789abcdef01234562", 1).unwrap()).expect("wait");
    assert_eq!(unknown_wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(unknown_wait.wait_owner, WaitOwner::Human("owner".into()));
    assert_eq!(unknown_wait.return_point, "recover");
    assert_eq!(unknown_wait.resume_state, ResumeState::Active);
    let missing_after = runs.get("0123456789abcdef01234563", 1).unwrap();
    assert_eq!(missing_after.outcome, Some(Outcome::Missing));
    assert_eq!(runs.run_state(missing_after), NodeState::Waiting);
    assert_eq!(runs.run_park_cause(missing_after), Some(ParkCause::NoTerminalToAdopt));
    let missing_wait = runs.run_wait(missing_after).expect("missing wait");
    assert_eq!(missing_wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(missing_wait.return_point, "recover");
    assert_eq!(missing_wait.resume_state, ResumeState::Active);
    assert!(missing_wait.wait_detail.contains("recovery_required"), "{missing_wait:?}");

    let second = reconcile(&mut runs, &facts, &barrier).expect("second reconcile");
    assert!(!second.changed);
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn restart_waits_unfinished_chain_without_advancing() {
    let dir = scratch();
    let worktree = dir.join("worktree");
    std::fs::create_dir_all(&worktree).expect("worktree");
    let barrier = Barrier::new(&dir);
    let workspaces = workspaces_at(&worktree);
    let mut reg = Registry::default();
    let live = live_terminal(&mut reg);
    let mut record = sample_record(NodeState::Active);
    record.terminal = Some(reg.terminals[&live].address.clone());
    let claim =
        ClaimSnapshot { scope: ClaimScope::Proven, files: vec!["a.txt".into()], resources: Vec::new(), position: None };
    record.chain = Some(TaskChain {
        current: 1,
        completed_ms: None,
        workspace_path: Some(worktree.to_string_lossy().into_owned()),
        branch: Some("topic/alpha".into()),
        steps: vec![
            ChainStep {
                task: TaskRef::direct("one", None),
                claim: claim.clone(),
                acceptance: vec!["true".into()],
                prompt: "do one".into(),
                state: StepState::Verified,
                evidence: Evidence { recorded: true, commit: Some("abc".into()), recorded_ms: Some(1500) },
                outcomes: vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }],
                prompt_sent_ms: Some(1200),
                final_text: String::new(),
            },
            ChainStep {
                task: TaskRef::direct("two", None),
                claim,
                acceptance: vec!["true".into()],
                prompt: "do two".into(),
                state: StepState::Active,
                evidence: Evidence::default(),
                outcomes: Vec::new(),
                prompt_sent_ms: None,
                final_text: String::new(),
            },
        ],
    });
    let id = record.run_id.clone();
    let mut runs = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
    let terminals = reg.terminals.clone();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };

    let report = reconcile(&mut runs, &facts, &barrier).expect("reconcile");
    assert!(report.changed);
    let after = runs.get(&id, 1).unwrap();
    assert_eq!(runs.run_state(after), NodeState::Waiting);
    let chain_wait = runs.run_wait(after).expect("wait");
    assert_eq!(chain_wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(chain_wait.wait_owner, WaitOwner::Human("owner".into()));
    assert_eq!(chain_wait.return_point, "chain");
    assert_eq!(chain_wait.resume_state, ResumeState::Active);
    assert_eq!(after.chain_verified_count(), 1);
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn missing_active_with_prior_outcome_is_parked_idempotently() {
    let dir = scratch();
    let barrier = Barrier::new(&dir);
    let workspaces = workspace::Table::default();
    let mut record = sample_record(NodeState::Active);
    record.terminal = Some("t98".into());
    record.workspace_id = None;
    record.outcome = Some(Outcome::Missing);
    let run_id = record.run_id.clone();
    let mut runs = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
    let terminals = BTreeMap::new();
    let lines = BTreeMap::new();
    let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 5000 };

    let first = reconcile(&mut runs, &facts, &barrier).expect("first reconcile");
    assert!(first.changed);
    let parked = runs.get(&run_id, 1).expect("record");
    assert_eq!(parked.outcome, Some(Outcome::Missing));
    assert_eq!(runs.run_state(parked), NodeState::Waiting);
    assert_eq!(runs.run_park_cause(parked), Some(ParkCause::NoTerminalToAdopt));

    let second = reconcile(&mut runs, &facts, &barrier).expect("second reconcile");
    assert!(!second.changed);
    assert_eq!(count(&second, Class::Intact), 1);
    std::fs::remove_dir_all(dir).expect("clean up");
}
