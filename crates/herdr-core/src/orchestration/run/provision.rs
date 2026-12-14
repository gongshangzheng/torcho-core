//! The ordered provision edge and the execute precondition: workspace, then
//! terminal, then lease. Each stage's effect is visible before the next begins,
//! and a refusal at any stage parks the run naming that stage.

use crate::orchestration::leases::{ApplyOutcome, Facts, Request, Store, TerminalFacts, TerminalState};
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::verdict::TerminalObservation;
use crate::orchestration::run::{Event, ParkKind, Run};
use crate::orchestration::types::LeaseRecord;
use crate::orchestration::types::WorkspaceRecord;
use crate::orchestration::workspace::create_workspace;
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use std::path::Path;

pub struct ProvisionParams<'a> {
    pub root: &'a Path,
    pub checkout: &'a Path,
    pub name: &'a str,
    pub branch: &'a str,
    pub base: &'a str,
}

pub struct ProvisionContext<'a> {
    pub workspaces: &'a mut crate::orchestration::workspace::Table,
    pub leases: &'a mut crate::orchestration::leases::Table,
    pub store: &'a Store,
}

/// Stage one: create (or reuse) the run's workspace through the shipped
/// workspace creation. Nothing else has happened yet when this returns.
pub async fn provision_workspace(
    workspaces: &mut crate::orchestration::workspace::Table,
    params: &ProvisionParams<'_>,
    now_ms: u64,
) -> Result<WorkspaceRecord, RpcError> {
    let outcome =
        create_workspace(workspaces, params.root, params.checkout, params.name, params.branch, params.base, now_ms)
            .await?;
    Ok(outcome.record)
}

fn lease_facts(terminal: &Terminal) -> Result<TerminalFacts, RpcError> {
    let observed = TerminalObservation::from_terminal(terminal);
    let pid = observed.pid.filter(|_| observed.live_with_pid).ok_or_else(|| {
        RpcError::new(
            crate::orchestration::leases::KIND_NOT_LIVE,
            format!("terminal {} is not live with a pid", terminal.address),
            "a lease binds a live terminal; start the run terminal first",
        )
    })?;
    Ok(TerminalFacts {
        address: terminal.address.clone(),
        state: TerminalState::Live,
        pid,
        started_ms: terminal.created_ms,
        exit_code: None,
        signal: None,
    })
}

/// Stage three: acquire the run's write lease against its live terminal through
/// the shipped decision point. The returned token is the capability for the
/// terminal's spawn environment; only its digest is stored on the record.
pub fn acquire_for_run(
    leases: &mut crate::orchestration::leases::Table,
    store: &Store,
    workspace: &WorkspaceRecord,
    terminal: &Terminal,
    now_ms: u64,
    supplied_digest: Option<String>,
) -> Result<(LeaseRecord, Vec<u8>), RpcError> {
    let facts = lease_facts(terminal)?;
    leases.workspace_paths.insert(workspace.workspace_id.clone(), workspace.path.clone());
    let request = Request {
        action: "acquire",
        workspace_id: workspace.workspace_id.clone(),
        lease_id: None,
        generation: None,
        capability_supplied: supplied_digest.is_some(),
        capability_digest: supplied_digest,
        terminal: Some(terminal.address.clone()),
        mode: Some(crate::orchestration::types::LeaseMode::Write),
        now_ms,
    };
    let gathered = Facts { barrier: store.barrier.is_set(), unreadable: leases.unreadable.clone() };
    match store.apply(leases, &request, &gathered, Some(&facts))? {
        ApplyOutcome::Granted { lease, token } => Ok((lease, token)),
        _ => Err(RpcError::internal("acquire produced an unexpected verdict")),
    }
}

/// The execute precondition, read from the terminal record: the program start
/// was observed (program_started_ms and a pid) and the program is not lost.
pub fn program_start_observed(terminal: &Terminal) -> bool {
    TerminalObservation::from_terminal(terminal).program_started
}

fn park_blocked(
    runs: &mut crate::orchestration::run::Table,
    run_id: &str,
    attempt: u32,
    detail: String,
    release: &str,
    now_ms: u64,
) -> Result<(), RpcError> {
    let observed = Observed {
        park_kind: Some(ParkKind::Blocked),
        park_detail: detail,
        park_release: release.to_string(),
        now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, run_id, attempt, Event::Park, &observed).map(|_| ())
}

/// The ordered provision edge. Workspace creation first, so its directory and
/// record exist before anything binds to them; the lease last, against the
/// already-started terminal. A refusal at any stage parks the run in ~Blocked~
/// naming that stage, and the terminal that was started stays alive with its
/// exit fact still observable on its record.
pub async fn provision_run(
    runs: &mut crate::orchestration::run::Table,
    context: &mut ProvisionContext<'_>,
    params: &ProvisionParams<'_>,
    run_id: &str,
    attempt: u32,
    terminal: &Terminal,
    now_ms: u64,
) -> Result<(Run, Vec<u8>), RpcError> {
    let workspace = match provision_workspace(context.workspaces, params, now_ms).await {
        Ok(record) => record,
        Err(err) => {
            park_blocked(
                runs,
                run_id,
                attempt,
                format!("workspace creation refused: {}", err.message),
                "workspace creation succeeds",
                now_ms,
            )?;
            return Err(err);
        }
    };
    let observed_terminal = TerminalObservation::from_terminal(terminal);
    if !observed_terminal.live_with_pid {
        let err = RpcError::new(
            crate::orchestration::leases::KIND_NOT_LIVE,
            format!("terminal {} is not live with a pid", terminal.address),
            "a lease binds a live terminal; start the run terminal first",
        );
        park_blocked(
            runs,
            run_id,
            attempt,
            format!(
                "terminal {} is not live with a pid (state, pid, and reason read from its record)",
                terminal.address
            ),
            "a live run terminal with a pid",
            now_ms,
        )?;
        return Err(err);
    }
    let (lease, token) = match acquire_for_run(context.leases, context.store, &workspace, terminal, now_ms, None) {
        Ok(pair) => pair,
        Err(err) => {
            park_blocked(
                runs,
                run_id,
                attempt,
                format!("lease acquisition refused: {}", err.message),
                "lease acquisition succeeds for this run",
                now_ms,
            )?;
            return Err(err);
        }
    };
    let mut record = runs
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    record.workspace_id = Some(workspace.workspace_id);
    record.terminal = Some(terminal.address.clone());
    record.lease_id = Some(lease.lease_id);
    runs.put(record)?;
    let observed = Observed {
        workspace_created: true,
        terminal_live_with_pid: true,
        lease_held_for_run: true,
        now_ms,
        ..Observed::default()
    };
    let provisioned = crate::orchestration::run::transition::apply(runs, run_id, attempt, Event::Provision, &observed)?;
    Ok((provisioned, token))
}

/// Admit a provisioned run to ~Executing~ when its program start is observed.
/// A terminal that has not started, or has been lost, never reaches
/// ~Executing~; the run parks in ~Blocked~ naming the missing observation.
pub fn mark_executing(
    runs: &mut crate::orchestration::run::Table,
    run_id: &str,
    attempt: u32,
    terminal: &Terminal,
    now_ms: u64,
) -> Result<Run, RpcError> {
    if !program_start_observed(terminal) {
        park_blocked(
            runs,
            run_id,
            attempt,
            format!(
                "terminal {} shows no observed program start: program_started_ms and pid read from its record, program lost is {}",
                terminal.address,
                terminal.program_lost()
            ),
            "the observed program start (program_started_ms and pid)",
            now_ms,
        )?;
        return Err(RpcError::new(
            "precondition_unmet",
            format!("execute requires the observed program start on terminal {}", terminal.address),
            "start the program and observe program_started_ms with a pid, then retry",
        ));
    }
    let observed = Observed { program_started: true, now_ms, ..Observed::default() };
    crate::orchestration::run::transition::apply(runs, run_id, attempt, Event::Execute, &observed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{State, sample_record};
    use crate::terminals::{NewTerminal, Registry};
    use std::process::Command;

    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn git(cwd: &Path, args: &[&str]) {
        let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("run git");
        assert!(out.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    }

    async fn setup() -> (Scratch, crate::orchestration::workspace::Table, std::path::PathBuf, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("hc-prov-test-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        let main = dir.join("main");
        std::fs::create_dir_all(&main).expect("repo dir");
        git(&main, &["init", "-b", "main"]);
        git(&main, &["config", "user.email", "test@example.invalid"]);
        git(&main, &["config", "user.name", "Test"]);
        std::fs::write(main.join("file.txt"), "one\n").expect("seed");
        git(&main, &["add", "."]);
        git(&main, &["commit", "-m", "one"]);
        let mut workspaces = crate::orchestration::workspace::Table::default();
        workspaces.register_repository(&main, 1000).await.expect("register");
        let root = dir.join("root");
        (Scratch(dir), workspaces, main, root)
    }

    fn live_terminal() -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(42);
            t.program_started_ms = Some(1500);
        }
        (reg, id)
    }

    fn admitted() -> crate::orchestration::run::Table {
        let mut record = sample_record(State::Admitted);
        record.terminal = None;
        record.workspace_id = None;
        record.lease_id = None;
        let mut runs = crate::orchestration::run::Table::default();
        runs.put(record).expect("admitted record");
        runs
    }

    #[tokio::test]
    async fn provision_runs_workspace_then_terminal_then_lease() {
        let (scratch, mut workspaces, main, root) = setup().await;
        let state = scratch.0.join("state");
        std::fs::create_dir_all(&state).expect("state");
        let store = Store::new(&state);
        let mut leases = crate::orchestration::leases::Table::default();
        let mut runs = admitted();
        let (reg, id) = live_terminal();
        let terminal = &reg.terminals[&id];
        let params =
            ProvisionParams { root: &root, checkout: &main, name: "alpha", branch: "topic/alpha", base: "main" };
        let mut context = ProvisionContext { workspaces: &mut workspaces, leases: &mut leases, store: &store };
        let (record, token) =
            provision_run(&mut runs, &mut context, &params, "0123456789abcdef01234567", 1, terminal, 2000)
                .await
                .expect("provision applies");

        assert_eq!(record.state, State::Provisioned);
        let workspace_id = record.workspace_id.expect("bound workspace");
        let workspace = workspaces.workspaces.get(&workspace_id).expect("the workspace record stands");
        assert!(Path::new(&workspace.path).join("file.txt").exists(), "workspace created first, on disk");
        let lease_id = record.lease_id.expect("bound lease");
        let lease = leases.leases.get(&lease_id).expect("the lease record stands");
        assert_eq!(lease.terminal, terminal.address, "the lease binds the started terminal");
        assert_eq!(lease.pid, 42);
        assert_eq!(token.len(), 32, "the capability is handed to the dispatch path");
        let lease_json = serde_json::to_string(lease).expect("serializes");
        let token_hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
        assert!(!lease_json.contains(&token_hex) && !lease_json.contains("token"), "only the digest is stored");
        assert!(program_start_observed(terminal), "the started terminal satisfies execute's precondition");
    }

    #[tokio::test]
    async fn a_lease_refusal_parks_blocked_and_leaves_the_terminal_alive() {
        let (scratch, mut workspaces, main, root) = setup().await;
        let state = scratch.0.join("state");
        std::fs::create_dir_all(&state).expect("state");
        let store = Store::new(&state);
        let mut leases = crate::orchestration::leases::Table::default();
        let params =
            ProvisionParams { root: &root, checkout: &main, name: "alpha", branch: "topic/alpha", base: "main" };
        let workspace = provision_workspace(&mut workspaces, &params, 1000).await.expect("workspace first");
        assert!(Path::new(&workspace.path).exists(), "stage one is observable on disk");

        let (reg, holder_id) = live_terminal();
        let holder = &reg.terminals[&holder_id];
        let (held, _token) = acquire_for_run(&mut leases, &store, &workspace, holder, 1100, None)
            .expect("another writer holds it first");
        assert_eq!(leases.leases.len(), 1);

        let (run_reg, run_id_num) = live_terminal();
        let run_terminal = &run_reg.terminals[&run_id_num];
        let mut runs = admitted();
        let mut context = ProvisionContext { workspaces: &mut workspaces, leases: &mut leases, store: &store };
        let err = provision_run(&mut runs, &mut context, &params, "0123456789abcdef01234567", 1, run_terminal, 2000)
            .await
            .expect_err("the workspace is held");
        assert_eq!(err.kind, crate::orchestration::leases::KIND_HELD);

        let parked = runs.get("0123456789abcdef01234567", 1).expect("parked record");
        assert_eq!(parked.state, State::Blocked, "the refusal parks, it does not provision");
        assert_eq!(parked.parked_from, Some(State::Admitted));
        let park = parked.park_reason.as_ref().expect("named");
        assert_eq!(park.kind, crate::orchestration::run::ParkKind::Blocked);
        assert!(park.detail.contains("lease"), "names the lease precondition: {}", park.detail);
        assert!(park.release_condition.contains("lease"), "names the release: {}", park.release_condition);
        assert!(parked.lease_id.is_none(), "no lease was bound");
        assert!(run_terminal.is_live() && run_terminal.pid == Some(42), "the started terminal stays alive");
        assert_eq!(leases.leases.len(), 1, "no second lease was written");
        assert!(leases.leases.contains_key(&held.lease_id), "the holder's lease stands");
    }

    #[test]
    fn execute_needs_the_observed_program_start() {
        let (reg, id) = live_terminal();
        let mut runs = crate::orchestration::run::Table::default();
        runs.put(sample_record(State::Provisioned)).expect("provisioned");
        let executing = mark_executing(&mut runs, "0123456789abcdef01234567", 1, &reg.terminals[&id], 2000)
            .expect("a started program executes");
        assert_eq!(executing.state, State::Executing);

        let (mut lost_reg, lost_id) = live_terminal();
        lost_reg.terminals.get_mut(&lost_id).expect("record").keep = true;
        lost_reg.finish(lost_id, None, None, "holder_lost", 2500);
        let lost = &lost_reg.terminals[&lost_id];
        assert!(lost.pid.is_none() && lost.program_lost(), "the kept record is live with its program lost");
        assert!(lost.program_started_ms.is_none(), "a kept record drops the start it had");
        assert!(!program_start_observed(lost), "lost is not started for this purpose");

        let mut runs = crate::orchestration::run::Table::default();
        runs.put(sample_record(State::Provisioned)).expect("provisioned");
        let err = mark_executing(&mut runs, "0123456789abcdef01234567", 1, lost, 3000)
            .expect_err("a lost program never reaches Executing");
        assert_eq!(err.kind, "precondition_unmet");
        let parked = runs.get("0123456789abcdef01234567", 1).expect("parked");
        assert_eq!(parked.state, State::Blocked);
        assert_eq!(parked.parked_from, Some(State::Provisioned));
        assert!(
            parked.park_reason.as_ref().expect("named").detail.contains("program start"),
            "names the missing observation"
        );

        let mut reg2 = Registry::default();
        let id2 = reg2
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        assert!(
            reg2.terminals[&id2].pid.is_none() && reg2.terminals[&id2].program_started_ms.is_none(),
            "no pid and no start"
        );
        let mut runs = crate::orchestration::run::Table::default();
        runs.put(sample_record(State::Provisioned)).expect("provisioned");
        assert!(
            mark_executing(&mut runs, "0123456789abcdef01234567", 1, &reg2.terminals[&id2], 2000).is_err(),
            "no pid, no Executing"
        );
        assert_ne!(runs.get("0123456789abcdef01234567", 1).expect("parked").state, State::Executing);
    }
}
