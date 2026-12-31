//! Daemon finish hook driving `core_sm::NodeState` transitions directly from
//! observed PTY exit facts. No 9-state or `ParkKind` logic remains.

use crate::orchestration::core_sm::{NodeEvent, NodeKind, NodeState, NodeTransitionContext, NodeWaitInfo, ResumeState};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::parking;
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict;
use crate::orchestration::run::{ParkCause, Round, Run, Survival, VerifyRecord};
use crate::orchestration::types::{RecoveryOwner, WaitOwner, WaitReason};
use crate::orchestration::verify_state;
use crate::orchestration::workspace::Table as WorkspaceTable;
use crate::rpc::RpcError;
use crate::runtime::TerminalObservation;
use crate::terminals::Terminal;

pub struct SpawnFlags {
    pub die_with_parent: bool,
}

pub fn spawn_flags(record: &Run) -> SpawnFlags {
    SpawnFlags { die_with_parent: record.survival == Survival::EphemeralParent }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Finish {
    Ignored,
    AlreadyObserved,
    Recorded,
    Verifying,
    OrphanedConverging { run_id: String, attempt: u32 },
    Waiting(ParkCause),
}

pub fn observe_finish(runs: &mut CoreStore, terminal: &Terminal, now_ms: u64) -> Result<Finish, RpcError> {
    observe_finish_in(runs, &WorkspaceTable::default(), terminal, now_ms)
}

pub fn observe_finish_in(
    runs: &mut CoreStore,
    workspaces: &WorkspaceTable,
    terminal: &Terminal,
    now_ms: u64,
) -> Result<Finish, RpcError> {
    let Some(record) = runs
        .runs()
        .values()
        .find(|record| {
            record.terminal.as_deref() == Some(terminal.address.as_str()) && !runs.run_state(record).is_terminal()
        })
        .cloned()
    else {
        return Ok(Finish::Ignored);
    };
    if record.last_exit.observed_ms.is_some() {
        return Ok(Finish::AlreadyObserved);
    }
    let state = runs.run_state(&record);
    let observation = TerminalObservation::from_terminal(terminal);
    if state == NodeState::Active && record.chain.is_some() && record.chain_complete() {
        return enter_verifying(runs, workspaces, &record, now_ms);
    }
    if observation.exit_proven {
        let mut next = record.clone();
        verdict::record_exit_fact(&mut next, &observation, now_ms);
        runs.put(next)?;
        if record.survival == Survival::EphemeralParent
            && record.parent_exited_ms.is_some()
            && !matches!(state, NodeState::Verifying)
        {
            if state == NodeState::Active {
                let exit_desc = match (terminal.exit_code, terminal.signal) {
                    (Some(code), _) => format!("exit code {code}"),
                    (_, Some(sig)) => format!("signal {sig}"),
                    _ => "observed exit".to_string(),
                };
                let wait_info = NodeWaitInfo {
                    wait_cause: WaitReason::OrphanedObserved,
                    wait_detail: format!("parent exited and child finished with {exit_desc}"),
                    wait_owner: WaitOwner::RecoveryOwner(if record.parent_terminal.is_some() {
                        RecoveryOwner::Parent
                    } else {
                        RecoveryOwner::Authority
                    }),
                    release_event: "cancel".into(),
                    return_point: "orphan_converge".into(),
                    resume_state: ResumeState::Active,
                    needs_you_id: None,
                };
                let observed = Observed::with_wait(now_ms, wait_info, ParkCause::OrphanedObserved);
                transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)?;
                return Ok(Finish::OrphanedConverging { run_id: record.run_id, attempt: record.attempt });
            }
            return Ok(Finish::Recorded);
        }
        if state != NodeState::Active {
            return Ok(Finish::Recorded);
        }
        if let Some(chain) = &record.chain
            && !record.chain_complete()
            && observation.reason.as_deref() != Some("killed")
        {
            let verified =
                chain.steps.iter().filter(|step| step.state == crate::orchestration::run::StepState::Verified).count();
            let remaining = chain.steps.get(chain.current).map(|step| step.task.leaf.clone()).unwrap_or_default();
            let wait_info = NodeWaitInfo {
                wait_cause: WaitReason::NeedsAuthority,
                wait_detail: format!(
                    "chain_incomplete: program exited after {verified} of {} steps verified; remaining step {remaining}",
                    chain.steps.len()
                ),
                wait_owner: runs.wait_owner_for_parent(&record),
                release_event: "signal_ready".into(),
                return_point: "chain".into(),
                resume_state: ResumeState::Active,
                needs_you_id: None,
            };
            let observed = Observed::with_wait(now_ms, wait_info, ParkCause::Other);
            transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)?;
            return Ok(Finish::Waiting(ParkCause::Other));
        }
    }
    if observation.reason.as_deref() == Some("killed") && state == NodeState::Active {
        let exit_desc = match (terminal.exit_code, terminal.signal) {
            (Some(code), _) => format!("exit code {code}"),
            (_, Some(sig)) => format!("signal {sig}"),
            _ => "no exit code and no signal".to_string(),
        };
        let chain_detail = match &record.chain {
            Some(chain) if !record.chain_complete() => {
                let verified = chain
                    .steps
                    .iter()
                    .filter(|step| step.state == crate::orchestration::run::StepState::Verified)
                    .count();
                format!("; chain incomplete: {verified}/{} steps verified", chain.steps.len())
            }
            _ => String::new(),
        };
        let wait_info = NodeWaitInfo {
            wait_cause: WaitReason::NeedsAuthority,
            wait_detail: format!(
                "killed: terminal {} was killed before a normal exit with {exit_desc}{chain_detail}",
                terminal.address
            ),
            wait_owner: runs.wait_owner_for_parent(&record),
            release_event: "signal_ready".into(),
            return_point: "execute".into(),
            resume_state: ResumeState::Active,
            needs_you_id: None,
        };
        let observed = Observed::with_wait(now_ms, wait_info, ParkCause::Other);
        transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)?;
        return Ok(Finish::Waiting(ParkCause::Other));
    }
    if observation.exit_proven {
        return enter_verifying(runs, workspaces, &record, now_ms);
    }
    if state == NodeState::Active {
        parking::park_run(runs, &record.run_id, record.attempt, Some(terminal), None, now_ms)?;
        let cause = parking::park_cause(&record, Some(terminal), None).unwrap_or(ParkCause::Other);
        return Ok(Finish::Waiting(cause));
    }
    Ok(Finish::Recorded)
}

pub fn settle_prompt_turn(
    runs: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    turn_event: &verdict::RunFactEvent,
    round: &Round,
    return_recorded: bool,
    now_ms: u64,
) -> Result<bool, RpcError> {
    let Some(record) = runs.get(run_id, attempt).cloned() else {
        return Ok(false);
    };
    let Some(node) = runs.run_node(&record) else {
        return Ok(false);
    };
    if node.node_kind != NodeKind::Prompt
        || node.state != NodeState::Active
        || record.is_long_lived()
        || record.chain.is_some()
    {
        return Ok(false);
    }
    let settlement = verdict::prompt_settlement_for_turn(&record, node, turn_event, round, return_recorded);
    if !settlement.ready() {
        return Ok(false);
    }
    let note = settlement.delivery_key.clone().unwrap_or_default();
    let observed = Observed {
        now_ms,
        ctx: NodeTransitionContext { prompt_settlement: Some(settlement), ..Default::default() },
        note,
        ..Default::default()
    };
    transition::apply(runs, &record.run_id, record.attempt, NodeEvent::NormalTurnEnd, &observed)?;
    Ok(true)
}

fn enter_verifying(
    runs: &mut CoreStore,
    workspaces: &WorkspaceTable,
    record: &Run,
    now_ms: u64,
) -> Result<Finish, RpcError> {
    if runs.run_node(record).is_some_and(|node| node.node_kind == NodeKind::Prompt) {
        return Ok(Finish::Recorded);
    }
    if let Some(entry) = verify_state::guard_entry(record, workspaces)? {
        let mut next = runs.get(&record.run_id, record.attempt).cloned().unwrap_or_else(|| record.clone());
        next.verify = Some(VerifyRecord {
            commit: entry.commit,
            summary: entry.summary,
            entered_ms: Some(now_ms),
            notified_ms: None,
        });
        runs.put(next)?;
    }
    let observed = Observed { now_ms, ..Default::default() };
    transition::apply(runs, &record.run_id, record.attempt, NodeEvent::NormalTurnEnd, &observed)?;
    Ok(Finish::Verifying)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::sample_record;
    use crate::terminals::{NewTerminal, Registry};

    fn git_workspace(tag: &str) -> std::path::PathBuf {
        let dir = crate::test_tmp().join(format!("hc-hooks-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("workspace dir");
        let git = |args: &[&str]| {
            let out = std::process::Command::new("git").arg("-C").arg(&dir).args(args).output().expect("git runs");
            assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.email", "test@example.invalid"]);
        git(&["config", "user.name", "Test"]);
        std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
        git(&["add", "."]);
        git(&["commit", "-m", "seed commit"]);
        dir
    }

    fn workspace_table(dir: &std::path::Path) -> WorkspaceTable {
        let mut workspaces = WorkspaceTable::default();
        workspaces.workspaces.insert(
            "ws-verify".into(),
            crate::orchestration::types::WorkspaceRecord {
                workspace_id: "ws-verify".into(),
                generation: 1,
                repo_id: "repo-verify".into(),
                path: dir.to_string_lossy().into_owned(),
                branch: "main".into(),
                created_ms: 1000,
                common_dir: dir.join(".git").to_string_lossy().into_owned(),
                name: "verify".into(),
            },
        );
        workspaces
    }

    fn registry_with(address_target: &mut String) -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(41);
            t.program_started_ms = Some(1500);
        }
        *address_target = reg.terminals[&id].address.clone();
        (reg, id)
    }

    #[test]
    fn finish_hook_is_idempotent_and_moves_to_verifying() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        let run_id = record.run_id.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        assert_eq!(observe_finish(&mut runs, &terminal, 3000).unwrap(), Finish::Verifying);
        assert_eq!(runs.run_state(runs.get(&run_id, 1).unwrap()), NodeState::Verifying);
        assert_eq!(observe_finish(&mut runs, &terminal, 3500).unwrap(), Finish::AlreadyObserved);
    }

    #[test]
    fn dirty_worktree_refuses_entering_verifying_and_names_files() {
        let dir = git_workspace("dirty");
        std::fs::write(dir.join("dirty.txt"), "uncommitted\n").expect("dirty file");
        let workspaces = workspace_table(&dir);
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        record.workspace_id = Some("ws-verify".into());
        let run_id = record.run_id.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        let error = observe_finish_in(&mut runs, &workspaces, &terminal, 3000).expect_err("dirty worktree is refused");
        assert_eq!(error.kind, verify_state::KIND_DIRTY_WORKTREE);
        assert!(error.message.contains("dirty.txt"), "{}", error.message);
        assert_eq!(runs.run_state(runs.get(&run_id, 1).expect("record")), NodeState::Active);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn clean_worktree_records_head_and_enters_verifying() {
        let dir = git_workspace("clean");
        let workspaces = workspace_table(&dir);
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        record.workspace_id = Some("ws-verify".into());
        let run_id = record.run_id.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        assert_eq!(observe_finish_in(&mut runs, &workspaces, &terminal, 3000).unwrap(), Finish::Verifying);
        let verified = runs.get(&run_id, 1).expect("record");
        assert_eq!(runs.run_state(verified), NodeState::Verifying);
        let verify = verified.verify.as_ref().expect("entry commit recorded");
        assert_eq!(verify.commit.len(), 40);
        assert!(verify.summary.ends_with(" seed commit"), "{}", verify.summary);
        assert_eq!(verify.entered_ms, Some(3000));
        assert_eq!(verify.notified_ms, None);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn holder_lost_and_killed_enter_waiting() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        let run_id = record.run_id.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        reg.finish(id, None, None, "holder_lost", 2000);
        let terminal = reg.terminals[&id].clone();
        assert_eq!(observe_finish(&mut runs, &terminal, 3000).unwrap(), Finish::Waiting(ParkCause::HolderLost));
        assert_eq!(runs.run_state(runs.get(&run_id, 1).unwrap()), NodeState::Waiting);
        assert_eq!(runs.run_park_cause(runs.get(&run_id, 1).unwrap()), Some(ParkCause::HolderLost));
        let wait = runs.run_wait(runs.get(&run_id, 1).unwrap()).expect("wait");
        assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
        assert_eq!(wait.wait_owner, WaitOwner::Human("owner".into()));
        assert_eq!(wait.return_point, "execute");
        assert_eq!(wait.resume_state, ResumeState::Active);
    }

    #[test]
    fn parent_exited_ephemeral_child_waits_as_orphaned_observed() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        record.survival = Survival::EphemeralParent;
        record.parent_terminal = Some("t1".into());
        record.parent_exited_ms = Some(1900);
        let run_id = record.run_id.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        reg.finish(id, None, Some(15), "killed", 2000);
        let terminal = reg.terminals[&id].clone();
        assert_eq!(
            observe_finish(&mut runs, &terminal, 2100).unwrap(),
            Finish::OrphanedConverging { run_id: run_id.clone(), attempt: 1 }
        );
        let waiting = runs.get(&run_id, 1).unwrap();
        assert_eq!(runs.run_state(waiting), NodeState::Waiting);
        assert_eq!(runs.run_park_cause(waiting), Some(ParkCause::OrphanedObserved));
        let wait = runs.run_wait(waiting).expect("wait");
        assert_eq!(wait.wait_cause, WaitReason::OrphanedObserved);
        assert_eq!(wait.wait_owner, WaitOwner::RecoveryOwner(RecoveryOwner::Parent));
        assert_eq!(wait.return_point, "orphan_converge");
        assert_eq!(wait.resume_state, ResumeState::Active);
    }

    #[test]
    fn prompt_exit_records_exit_fact_without_entering_verifying() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(address);
        let run_id = record.run_id.clone();
        let node_uuid = record.node_uuid.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record, NodeState::Active);
        runs.state_mut().nodes.get_mut(&node_uuid).expect("node").node_kind =
            crate::orchestration::core_sm::NodeKind::Prompt;
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        assert_eq!(observe_finish(&mut runs, &terminal, 3000).unwrap(), Finish::Recorded);
        let after = runs.get(&run_id, 1).expect("record");
        assert_eq!(runs.run_state(after), NodeState::Active);
        assert_eq!(after.last_exit.code, Some(0));
        assert_eq!(after.last_exit.observed_ms, Some(3000));
        assert!(!after.evidence.recorded);
    }

    #[test]
    fn settle_prompt_turn_completes_once_and_rejects_stale_or_unready_turns() {
        let mut record = sample_record(NodeState::Active);
        record.parent_terminal = Some("t-parent".into());
        let run_id = record.run_id.clone();
        let node_uuid = record.node_uuid.clone();
        let mut runs = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut runs, record.clone(), NodeState::Active);

        let done_round = Round {
            round: 1,
            state: "done".into(),
            ended_ms: 2000,
            final_text: "final reply".into(),
            delivered_ms: None,
        };
        let turn_event = verdict::record_turn_end_fact(&mut record, 1, false, 2000);

        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &done_round, true, 2000).unwrap());
        assert_eq!(runs.run_state(runs.get(&run_id, 1).unwrap()), NodeState::Active);

        runs.state_mut().nodes.get_mut(&node_uuid).expect("node").node_kind = NodeKind::Prompt;

        let waiting_event = verdict::record_turn_end_fact(&mut record, 1, true, 2000);
        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &waiting_event, &done_round, true, 2000).unwrap());
        let idle_round = Round { state: "idle".into(), ..done_round.clone() };
        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &idle_round, true, 2000).unwrap());
        let blank_round = Round { final_text: "   ".into(), ..done_round.clone() };
        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &blank_round, true, 2000).unwrap());
        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &done_round, false, 2000).unwrap());
        assert_eq!(runs.run_state(runs.get(&run_id, 1).unwrap()), NodeState::Active);

        assert!(settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &done_round, true, 2500).unwrap());
        let after = runs.get(&run_id, 1).expect("record");
        assert_eq!(runs.run_state(after), NodeState::Completed);
        assert_eq!(after.outcome, Some(crate::orchestration::run::Outcome::Completed));
        assert_eq!(after.last_exit, crate::orchestration::run::LastExit::default());
        assert!(!after.evidence.recorded);
        let expected_key = format!("delivery:{}", verdict::prompt_turn_key(after, 1));
        assert_eq!(after.history.last().expect("edge").note, expected_key);
        let rev = runs.run_node(after).expect("node").revision;

        assert!(!settle_prompt_turn(&mut runs, &run_id, 1, &turn_event, &done_round, true, 3000).unwrap());
        assert_eq!(runs.run_node(runs.get(&run_id, 1).unwrap()).expect("node").revision, rev);
    }
}
