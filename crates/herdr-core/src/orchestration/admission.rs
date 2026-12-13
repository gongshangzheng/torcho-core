//! Admission's decision layer: the window and its slots, the plan a pass
//! produces, the pass itself, and the wake state machine. It reads records and
//! writes none; the sampling it depends on lives in `sample` and is re-exported
//! here so callers see one module.

use crate::orchestration::graph::{self, Claim, Conflict, HeldBy, Leaf, Refusal, Scope};
use crate::orchestration::run::{ParkCause, State};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub mod sample;
pub use sample::{
    Exec, KIND_SAMPLE, LOAD_PER_CPU_MAX, PROBE, SAFETY_FLOOR_BYTES, SAMPLE_MAX_AGE_MS, SAMPLE_TIMEOUT_MS, Sample,
    WORKER_RESERVE_BYTES, fresh, local, parse, remote,
};

/// Admissions one pass may make; the window still bounds the concurrent total.
pub const MAX_ADMISSIONS_PER_PASS: usize = 2;
/// The periodic pass that backstops a lost notification.
pub const SAFETY_NET_MS: u64 = 5_000;

pub const KIND_STARTUP: &str = "startup_reconcile_pending";

/// One change in one repository, as a pass is asked to consider it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub repo_id: String,
    pub checkout: PathBuf,
    pub change: String,
}

/// One non-terminal run, copied under the state lock. Everything the pass
/// needs from a run record, and nothing that a second read would sharpen.
#[derive(Clone, Debug, PartialEq)]
pub struct RunFact {
    pub run_id: String,
    pub attempt: u32,
    pub state: State,
    pub change: String,
    pub leaf: String,
    pub terminal: Option<String>,
    pub machine: Option<String>,
    pub workspace: Option<String>,
    pub cause: Option<ParkCause>,
}

/// What a pass reads from the daemon, gathered under the state lock with no IO.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Facts {
    pub now_ms: u64,
    /// Whether the startup reconcile has run. Admission refuses every leaf
    /// until it has.
    pub startup_reconciled: bool,
    pub runs: Vec<RunFact>,
    /// Workspace id to the repository it belongs to.
    pub repos: BTreeMap<String, String>,
    /// Terminal address to whether its program is running.
    pub live: BTreeMap<String, bool>,
    /// When each (change, leaf) was first seen startable, for the order.
    pub ready_since: BTreeMap<(String, String), u64>,
}

impl Facts {
    pub fn gather(
        st: &crate::runtime::State,
        startup_reconciled: bool,
        now_ms: u64,
        ready_since: BTreeMap<(String, String), u64>,
    ) -> Facts {
        let repos = st
            .orchestration
            .workspaces
            .workspaces
            .values()
            .map(|workspace| (workspace.workspace_id.clone(), workspace.repo_id.clone()))
            .collect();
        let live = st
            .reg
            .terminals
            .values()
            .map(|terminal| (terminal.address.clone(), terminal.is_live() && !terminal.program_lost()))
            .collect();
        let runs = st
            .orchestration
            .runs
            .runs
            .values()
            .filter(|run| !run.state.is_terminal())
            .map(|run| RunFact {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                state: run.state,
                change: run.task.change.clone(),
                leaf: run.task.leaf.clone(),
                terminal: run.terminal.clone(),
                machine: run.machine.clone(),
                workspace: run.workspace_id.clone(),
                cause: run.park_reason.as_ref().map(|park| park.cause),
            })
            .collect();
        Facts { now_ms, startup_reconciled, runs, repos, live, ready_since }
    }

    fn terminal_live(&self, address: Option<&str>) -> bool {
        address.and_then(|address| self.live.get(address)).copied().unwrap_or(false)
    }

    /// Slots the records say are taken. A run whose program is running or about
    /// to run holds one; a settled, verified or reaped run holds none, which is
    /// what makes a finished worker's slot refillable at once.
    pub fn recorded_slots(&self) -> u32 {
        self.runs.iter().filter(|run| slot_occupied(run, &self.live)).count() as u32
    }

    /// Live terminals bound to non-terminal runs, the count the sample carries.
    pub fn live_run_terminals(&self) -> u32 {
        self.runs.iter().filter(|run| self.terminal_live(run.terminal.as_deref())).count() as u32
    }

    fn repo_of(&self, run: &RunFact) -> Option<&String> {
        run.workspace.as_ref().and_then(|workspace| self.repos.get(workspace))
    }
}

pub fn slot_occupied(run: &RunFact, live: &BTreeMap<String, bool>) -> bool {
    let running =
        |address: &Option<String>| address.as_ref().and_then(|address| live.get(address)).copied().unwrap_or(false);
    match run.state {
        State::Admitted | State::Provisioned | State::Executing => true,
        State::Blocked | State::NeedsHuman => running(&run.terminal),
        _ => false,
    }
}

/// The window this sample allows, and the occupancy it is read against.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct Capacity {
    pub host: Option<String>,
    pub window: u32,
    pub slots_in_use: u32,
    pub load_limited: bool,
    pub load1: f64,
    pub cpus: u32,
    pub available_bytes: u64,
}

/// `capacity` is derived, never counted twice: occupancy is the larger of the
/// recorded slots and the sampled live terminal count, and the window is zero
/// at the load ceiling, otherwise the memory past the floor divided by the
/// per-worker reserve.
pub fn capacity(sample: &Sample, recorded_slots: u32) -> Capacity {
    let cpus = sample.cpus.max(1);
    let load_limited = sample.load1 / f64::from(cpus) >= LOAD_PER_CPU_MAX;
    let memory = sample.available_bytes.saturating_sub(SAFETY_FLOOR_BYTES) / WORKER_RESERVE_BYTES;
    Capacity {
        host: sample.host.clone(),
        window: if load_limited { 0 } else { u32::try_from(memory).unwrap_or(u32::MAX) },
        slots_in_use: recorded_slots.max(sample.live_run_terminals.unwrap_or(0)),
        load_limited,
        load1: sample.load1,
        cpus,
        available_bytes: sample.available_bytes,
    }
}

/// Why a ready leaf was not admitted. One reason per leaf, the one that
/// stopped it first.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HeldReason {
    StartupReconcilePending,
    ArtifactsNotAccepted,
    SampleUnavailable,
    ResourcePressure,
    WindowFull,
    WriteDomainConflict,
    ResourceConflict,
    Capped,
}

impl HeldReason {
    pub fn name(&self) -> &'static str {
        match self {
            HeldReason::StartupReconcilePending => "startup_reconcile_pending",
            HeldReason::ArtifactsNotAccepted => "artifacts_not_accepted",
            HeldReason::SampleUnavailable => "sample_unavailable",
            HeldReason::ResourcePressure => "resource_pressure",
            HeldReason::WindowFull => "window_full",
            HeldReason::WriteDomainConflict => "write_domain_conflict",
            HeldReason::ResourceConflict => "resource_conflict",
            HeldReason::Capped => "capped",
        }
    }
}

/// A leaf that is ready and was not admitted, with the one reason and the
/// conflict that produced it when there is one.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Held {
    pub leaf: String,
    pub position: String,
    pub reason: HeldReason,
    pub detail: String,
    pub conflict: Option<Conflict>,
}

/// A leaf a pass would admit: everything the delegate call needs, and the slot
/// it would take. Read-only output; the pass creates no record.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Admission {
    pub change: String,
    pub leaf: String,
    pub position: String,
    pub workspace_name: String,
    pub role: String,
    pub driver: Option<String>,
    pub patterns: Vec<String>,
    pub resources: Vec<String>,
    pub slot: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LiveRun {
    pub run_id: String,
    pub attempt: u32,
    pub state: State,
    pub change: String,
    pub leaf: String,
    pub repo_id: Option<String>,
    pub terminal: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Reclaim {
    pub run_id: String,
    pub attempt: u32,
    pub state: State,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Person {
    pub run_id: String,
    pub attempt: u32,
    pub cause: String,
}

/// One change's verdict in a pass.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TargetResult {
    pub repo_id: String,
    pub change: String,
    pub capacity: Option<Capacity>,
    pub ready: Vec<Admission>,
    pub not_admitted: Vec<Held>,
    /// The refusal that kept this change from admitting at all: an unreadable
    /// graph, unaccepted artifacts, the sample, or the startup reconcile.
    pub refusal: Option<Refusal>,
}

/// What a pass decided. Read-only: nothing here is a record.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Plan {
    pub evaluated_ms: u64,
    pub targets: Vec<TargetResult>,
    pub runs: Vec<LiveRun>,
    pub reclaim: Vec<Reclaim>,
    pub awaiting_a_person: Vec<Person>,
}

impl Plan {
    pub fn admitted(&self) -> usize {
        self.targets.iter().map(|target| target.ready.len()).sum()
    }

    pub fn held(&self) -> usize {
        self.targets.iter().map(|target| target.not_admitted.len()).sum()
    }
}

/// The change graph documents of one pass, by change name.
pub type Graphs = BTreeMap<String, Result<graph::GraphFacts, RpcError>>;

fn whole(leaf: &str) -> Claim {
    Claim {
        leaf: leaf.to_string(),
        position: leaf.to_string(),
        scope: Scope::WholeRepository,
        patterns: Vec::new(),
        resources: Vec::new(),
    }
}

fn claim_of(graphs: &Graphs, change: &str, leaf: &str) -> Claim {
    let Some(Ok(source)) = graphs.get(change) else { return whole(leaf) };
    source.leaves.iter().find(|candidate| candidate.id == leaf).map_or_else(|| whole(leaf), Claim::of)
}

struct Candidate<'a> {
    target: usize,
    change: &'a str,
    leaf: &'a Leaf,
    claim: Claim,
    since: u64,
}

/// The pass's decision. Runs under the core state lock, performs no IO, and
/// writes nothing; the plan is its whole output.
pub fn plan(targets: &[Target], facts: &Facts, graphs: &Graphs, sample: &Result<Sample, RpcError>) -> Plan {
    debug_assert!(crate::runtime::holding_state_lock(), "the admission plan runs under the core state lock");
    let mut plan = Plan {
        evaluated_ms: facts.now_ms,
        targets: targets
            .iter()
            .map(|target| TargetResult {
                repo_id: target.repo_id.clone(),
                change: target.change.clone(),
                capacity: None,
                ready: Vec::new(),
                not_admitted: Vec::new(),
                refusal: None,
            })
            .collect(),
        runs: facts
            .runs
            .iter()
            .map(|run| LiveRun {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                state: run.state,
                change: run.change.clone(),
                leaf: run.leaf.clone(),
                repo_id: facts.repo_of(run).cloned(),
                terminal: run.terminal.clone(),
            })
            .collect(),
        reclaim: facts
            .runs
            .iter()
            .filter(|run| matches!(run.state, State::Settled | State::Verified | State::Reaped))
            .map(|run| Reclaim { run_id: run.run_id.clone(), attempt: run.attempt, state: run.state })
            .collect(),
        awaiting_a_person: facts
            .runs
            .iter()
            .filter(|run| run.state == State::NeedsHuman)
            .map(|run| Person {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                cause: run.cause.unwrap_or(ParkCause::Unspecified).name().to_string(),
            })
            .collect(),
    };

    if !facts.startup_reconciled {
        for (index, target) in targets.iter().enumerate() {
            plan.targets[index].refusal = Some(Refusal::of(&RpcError::new(
                KIND_STARTUP,
                format!(
                    "the startup reconcile of run records has not run, so no leaf of {} is admitted",
                    target.change
                ),
                "wait for the daemon's startup reconcile to finish; admission resumes on the next wake",
            )));
        }
    }
    let capacity = match sample {
        Ok(sample) => Some(capacity(sample, facts.recorded_slots())),
        Err(_) => None,
    };
    for (index, target) in targets.iter().enumerate() {
        plan.targets[index].capacity = capacity.clone();
        match graphs.get(&target.change) {
            Some(Ok(source)) => {
                if let Err(error) = &source.accepted {
                    plan.targets[index].refusal = Some(Refusal::of(error));
                }
            }
            Some(Err(error)) => plan.targets[index].refusal = Some(Refusal::of(error)),
            None => {
                plan.targets[index].refusal = Some(Refusal::of(&RpcError::new(
                    graph::KIND_UNREADABLE,
                    format!("no graph was read for change {}", target.change),
                    "read the change's task graph before deciding about its leaves",
                )));
            }
        }
    }

    let mut candidates: Vec<Candidate<'_>> = Vec::new();
    for (index, target) in targets.iter().enumerate() {
        let Some(Ok(source)) = graphs.get(&target.change) else { continue };
        for leaf in source.leaves.iter().filter(|leaf| {
            graph::startable(leaf) && !facts.runs.iter().any(|run| run.change == target.change && run.leaf == leaf.id)
        }) {
            let since =
                facts.ready_since.get(&(target.change.clone(), leaf.id.clone())).copied().unwrap_or(facts.now_ms);
            candidates.push(Candidate { target: index, change: &target.change, leaf, claim: Claim::of(leaf), since });
        }
    }
    candidates.sort_by(|one, two| (one.since, one.change, &one.leaf.id).cmp(&(two.since, two.change, &two.leaf.id)));

    let mut admitted: Vec<(&str, &str)> = Vec::new();
    for candidate in candidates {
        let refusal = plan.targets[candidate.target].refusal.clone();
        let mut hold = |reason: HeldReason, detail: String, conflict: Option<Conflict>| {
            plan.targets[candidate.target].not_admitted.push(Held {
                leaf: candidate.leaf.id.clone(),
                position: candidate.leaf.position.clone(),
                reason,
                detail,
                conflict,
            });
        };
        if !facts.startup_reconciled {
            hold(HeldReason::StartupReconcilePending, "the startup reconcile has not run".into(), None);
            continue;
        }
        if let Some(refusal) = &refusal {
            let reason = if refusal.kind == graph::KIND_UNACCEPTED {
                HeldReason::ArtifactsNotAccepted
            } else if refusal.kind == KIND_SAMPLE {
                HeldReason::SampleUnavailable
            } else {
                HeldReason::StartupReconcilePending
            };
            hold(reason, refusal.message.clone(), None);
            continue;
        }
        let Some(capacity) = capacity.clone() else {
            let detail = sample
                .as_ref()
                .err()
                .map(|error| error.message.clone())
                .unwrap_or_else(|| "the sample could not be taken".into());
            hold(HeldReason::SampleUnavailable, detail, None);
            continue;
        };
        if let Some(conflict) = first_conflict(&candidate, targets, facts, graphs, &admitted) {
            let reason = match conflict.crash {
                graph::Crash::Resource { .. } => HeldReason::ResourceConflict,
                _ => HeldReason::WriteDomainConflict,
            };
            let detail = conflict.detail();
            hold(reason, detail, Some(conflict));
            continue;
        }
        let slot = capacity.slots_in_use.wrapping_add(admitted.len() as u32);
        if capacity.window == 0 {
            hold(
                HeldReason::ResourcePressure,
                if capacity.load_limited {
                    format!("load {} is at the ceiling on {} CPUs", capacity.load1, capacity.cpus)
                } else {
                    format!(
                        "less than the {} MiB floor plus one {} MiB worker reserve is available",
                        SAFETY_FLOOR_BYTES >> 20,
                        WORKER_RESERVE_BYTES >> 20
                    )
                },
                None,
            );
            continue;
        }
        if slot >= capacity.window {
            hold(HeldReason::WindowFull, format!("the window of {} is occupied", capacity.window), None);
            continue;
        }
        if admitted.len() >= MAX_ADMISSIONS_PER_PASS {
            hold(
                HeldReason::Capped,
                format!("this pass admits at most {MAX_ADMISSIONS_PER_PASS}; the window still has room"),
                None,
            );
            continue;
        }
        let workspace_name =
            graph::checkout(candidate.leaf).ok().flatten().unwrap_or_else(|| candidate.leaf.position.clone());
        plan.targets[candidate.target].ready.push(Admission {
            change: candidate.change.to_string(),
            leaf: candidate.leaf.id.clone(),
            position: candidate.leaf.position.clone(),
            workspace_name,
            role: candidate.leaf.task_role.clone().unwrap_or_else(|| "worker".to_string()),
            driver: candidate.leaf.driver.clone(),
            patterns: candidate.leaf.files.clone(),
            resources: candidate.leaf.resources.clone(),
            slot,
        });
        admitted.push((candidate.change, candidate.leaf.id.as_str()));
    }
    plan
}

fn first_conflict(
    candidate: &Candidate<'_>,
    targets: &[Target],
    facts: &Facts,
    graphs: &Graphs,
    admitted: &[(&str, &str)],
) -> Option<Conflict> {
    let position_of = |change: &str, leaf: &str| {
        graphs
            .get(change)
            .and_then(|source| source.as_ref().ok())
            .and_then(|source| source.leaves.iter().find(|candidate| candidate.id == leaf))
            .map_or_else(|| leaf.to_string(), |found| found.position.clone())
    };
    let repo = &targets[candidate.target].repo_id;
    for run in &facts.runs {
        let same_repo = facts.repo_of(run).is_none_or(|run_repo| run_repo == repo);
        if !same_repo {
            continue;
        }
        let holder = claim_of(graphs, &run.change, &run.leaf);
        let position = position_of(&run.change, &run.leaf);
        let held = HeldBy::Run {
            run_id: run.run_id.clone(),
            attempt: run.attempt,
            state: run.state.name().to_string(),
            leaf: run.leaf.clone(),
            position,
        };
        if let Some(conflict) = graph::conflict(&candidate.claim, &holder, held) {
            return Some(conflict);
        }
    }
    for (change, leaf) in admitted {
        if *change != candidate.change && *leaf == candidate.leaf.id {
            continue;
        }
        let holder = claim_of(graphs, change, leaf);
        let held = HeldBy::Leaf { leaf: (*leaf).to_string(), position: position_of(change, leaf) };
        if let Some(conflict) = graph::conflict(&candidate.claim, &holder, held) {
            return Some(conflict);
        }
    }
    None
}

/// One pass: gather under the lock, read the graphs and the sample with no lock
/// held, decide under the lock again. Writes nothing.
pub fn pass(
    core: &Arc<crate::runtime::Core>,
    targets: &[Target],
    runner: &graph::Runner<'_>,
    sample: impl Fn(u32, u64) -> Result<Sample, RpcError>,
    scheduler: &Scheduler,
) -> Plan {
    let now_ms = crate::runtime::now_ms();
    let startup_reconciled = core.startup_reconciled();
    let facts = {
        let st = core.lock();
        Facts::gather(&st, startup_reconciled, now_ms, scheduler.ready_since())
    };
    let graphs: Graphs = targets
        .iter()
        .map(|target| {
            let read = graph::Target { checkout: target.checkout.as_path(), change: target.change.as_str() };
            let source = graph::read(&read, runner)
                .map(|leaves| graph::GraphFacts { leaves, accepted: graph::accepted(&read, runner) });
            (target.change.clone(), source)
        })
        .collect();
    let sampled = sample(facts.live_run_terminals(), now_ms);
    let plan = {
        let _held = core.lock();
        plan(targets, &facts, &graphs, &sampled)
    };
    scheduler.observe(now_ms, &plan);
    plan
}

/// One pass's frame: whether it was asked for by a wake or taken by the safety
/// net because nothing woke it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Pass {
    pub safety_net: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    pub passes: u64,
    pub admissions: u64,
    pub capped: u64,
    pub safety_net_admissions: u64,
}

/// The wake state machine. A wake sets a flag, a pass takes it, and a wake that
/// arrives during a pass is not lost: it collapses into the next one. A pass
/// taken with no flag pending is a safety-net pass, which exists only to explain
/// a missed wake.
#[derive(Default)]
pub struct Scheduler {
    pending: AtomicBool,
    running: AtomicBool,
    passes: AtomicU64,
    admissions: AtomicU64,
    capped: AtomicU64,
    safety_net_admissions: AtomicU64,
    ready_since: Mutex<BTreeMap<(String, String), u64>>,
}

impl Scheduler {
    pub fn wake(&self) {
        self.pending.store(true, Ordering::SeqCst);
    }

    /// Take a pass if none is in flight. `safety_net` says no wake was pending,
    /// which is the only case in which an admission is a missed wake.
    pub fn take(&self) -> Option<Pass> {
        if self.running.swap(true, Ordering::SeqCst) {
            return None;
        }
        let woke = self.pending.swap(false, Ordering::SeqCst);
        Some(Pass { safety_net: !woke })
    }

    pub fn end(&self, pass: Pass, plan: &Plan) {
        let admitted = plan.admitted() as u64;
        let capped = plan
            .targets
            .iter()
            .flat_map(|target| target.not_admitted.iter())
            .filter(|held| held.reason == HeldReason::Capped)
            .count() as u64;
        self.passes.fetch_add(1, Ordering::SeqCst);
        self.admissions.fetch_add(admitted, Ordering::SeqCst);
        self.capped.fetch_add(capped, Ordering::SeqCst);
        if pass.safety_net && admitted > 0 {
            self.safety_net_admissions.fetch_add(admitted, Ordering::SeqCst);
            let _ = writeln!(
                std::io::stderr(),
                "core: admission admitted {admitted} with no wake pending; a wake was missed (safety net)"
            );
        }
        self.running.store(false, Ordering::SeqCst);
    }

    pub fn counters(&self) -> Counters {
        Counters {
            passes: self.passes.load(Ordering::SeqCst),
            admissions: self.admissions.load(Ordering::SeqCst),
            capped: self.capped.load(Ordering::SeqCst),
            safety_net_admissions: self.safety_net_admissions.load(Ordering::SeqCst),
        }
    }

    pub fn ready_since(&self) -> BTreeMap<(String, String), u64> {
        self.ready_since.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }

    /// Remember when each startable leaf was first seen, and forget the leaves
    /// that are no longer startable. First-seen times live in memory only, so
    /// after a restart every leaf ties and the order falls to change and leaf
    /// id; nothing else the plan needs is lost, because every other input is a
    /// record.
    pub fn observe(&self, now_ms: u64, plan: &Plan) {
        let mut seen = self.ready_since.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut here = BTreeSet::new();
        for target in &plan.targets {
            for admission in &target.ready {
                here.insert((target.change.clone(), admission.leaf.clone()));
            }
            for held in &target.not_admitted {
                here.insert((target.change.clone(), held.leaf.clone()));
            }
        }
        seen.retain(|key, _| here.contains(key));
        for key in here {
            seen.entry(key).or_insert(now_ms);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::orchestration::graph::{Entry, GraphFacts};
    use crate::orchestration::run::with_lock;

    fn leaf(position: &str, files: &[&str], resources: &[&str]) -> Leaf {
        Leaf {
            id: format!("id-{position}"),
            position: position.into(),
            title: format!("leaf {position}"),
            state: "TODO".into(),
            files: files.iter().map(|file| file.to_string()).collect(),
            resources: resources.iter().map(|token| token.to_string()).collect(),
            entry: Entry { ready: true, blocked_by: Vec::new() },
            ..Default::default()
        }
    }

    fn source(leaves: Vec<Leaf>) -> Result<GraphFacts, RpcError> {
        Ok(GraphFacts { leaves, accepted: Ok(()) })
    }

    fn target(change: &str) -> Target {
        Target { repo_id: "repo1".into(), checkout: PathBuf::from("/tmp"), change: change.into() }
    }

    fn facts_of(runs: Vec<RunFact>) -> Facts {
        Facts { now_ms: 1_000, startup_reconciled: true, runs, ..Facts::default() }
    }

    fn run_fact(id: &str, state: State, change: &str, leaf: &str) -> RunFact {
        RunFact {
            run_id: id.into(),
            attempt: 1,
            state,
            change: change.into(),
            leaf: leaf.into(),
            terminal: Some("t1".into()),
            machine: None,
            workspace: Some("w1".into()),
            cause: None,
        }
    }

    fn sample(available_mb: u64, load1: f64, cpus: u32, terminals: Option<u32>) -> Sample {
        Sample {
            host: None,
            load1,
            cpus,
            available_bytes: available_mb << 20,
            live_run_terminals: terminals,
            sampled_ms: 1_000,
        }
    }

    fn derive(targets: &[Target], facts: &Facts, graphs: &Graphs, sampled: &Result<Sample, RpcError>) -> Plan {
        with_lock(|| plan(targets, facts, graphs, sampled))
    }

    type Homes = (Vec<Target>, BTreeMap<String, Result<GraphFacts, RpcError>>, Result<Sample, RpcError>);

    fn homes() -> Homes {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.3", &["c.rs"], &[])]),
        )]);
        let sampled = Ok(sample(8_192, 0.1, 4, Some(0)));
        (targets, graphs, sampled)
    }

    #[test]
    fn window_follows_memory() {
        let plenty = capacity(&sample(8_192, 0.5, 8, Some(0)), 0);
        assert_eq!(plenty.window, 6, "8 GiB minus the 2 GiB floor is six 1 GiB workers");
        assert!(!plenty.load_limited);
        let tight = capacity(&sample(2_512, 0.5, 8, Some(0)), 0);
        assert_eq!(tight.window, 0, "below the floor plus one reserve is no room");
        let recorded = capacity(&sample(8_192, 0.5, 8, Some(1)), 3);
        assert_eq!(recorded.slots_in_use, 3, "the larger of the recorded and the sampled occupancy");
    }

    #[test]
    fn load_stops_growth() {
        let busy = capacity(&sample(8_192, 8.0, 8, Some(0)), 0);
        assert_eq!(busy.window, 0);
        assert!(busy.load_limited);
        let calm = capacity(&sample(8_192, 3.9, 8, Some(0)), 0);
        assert!(calm.window > 0, "just under one per CPU still has room");
    }

    #[test]
    fn recorded_occupancy_defers_to_the_sample() {
        let recorded = capacity(&sample(8_192, 0.1, 8, Some(2)), 1);
        assert_eq!(recorded.slots_in_use, 2, "a live terminal the records missed still occupies a slot");
        let fewer = capacity(&sample(8_192, 0.1, 8, Some(0)), 2);
        assert_eq!(fewer.slots_in_use, 2, "a record the sample cannot see still occupies a slot");
    }

    #[test]
    fn a_shrinking_window_never_revokes_a_reservation() {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.9", &["z.rs"], &[])]),
        )]);
        let facts = facts_of(vec![run_fact("0123456789abcdef01234567", State::Admitted, "c", "id-1.9")]);
        let shrunk = derive(&targets, &facts, &graphs, &Ok(sample(2_512, 0.1, 4, Some(0))));
        assert_eq!(shrunk.admitted(), 0, "a window of zero admits nothing");
        assert_eq!(shrunk.runs.len(), 1, "and revokes nothing: the admitted run is still recorded in the plan");
        assert_eq!(shrunk.runs[0].state, State::Admitted);
        let held = &shrunk.targets[0].not_admitted;
        assert_eq!(held[0].reason, HeldReason::ResourcePressure);
        let grown = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 4, Some(1))));
        assert_eq!(grown.admitted(), 2, "with room again, the pass admits");
    }

    #[test]
    fn a_capped_pass_admits_two_and_names_the_rest() {
        let (targets, graphs, sampled) = homes();
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &sampled);
        assert_eq!(plan.admitted(), 2, "the window admits three but the cap is two");
        assert_eq!(plan.targets[0].ready[0].leaf, "id-1.1", "the earliest leaf goes first");
        assert_eq!(plan.targets[0].ready[1].slot, 1, "slots are the pass's own reservations");
        let held = &plan.targets[0].not_admitted;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].reason, HeldReason::Capped);
        assert!(held[0].detail.contains("at most 2"), "{}", held[0].detail);
    }

    #[test]
    fn a_window_full_holds_before_the_cap() {
        let (targets, graphs, _) = homes();
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(3_072, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 1, "a window of one admits one");
        assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::WindowFull);
    }

    #[test]
    fn a_write_domain_conflict_holds_the_later_leaf() {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
        )]);
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 1, "two intersecting scopes never share a pass");
        let held = &plan.targets[0].not_admitted[0];
        assert_eq!(held.reason, HeldReason::WriteDomainConflict);
        let conflict = held.conflict.as_ref().expect("the conflict is carried");
        assert_eq!(
            conflict.holder,
            crate::orchestration::graph::HeldBy::Leaf { leaf: "id-1.1".into(), position: "1.1".into() }
        );
        assert_eq!(held.detail, conflict.detail());
    }

    #[test]
    fn a_resource_conflict_holds_the_later_leaf() {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["a.rs"], &["worktree/neomacs"]), leaf("1.2", &["b.rs"], &["worktree/neomacs"])]),
        )]);
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 1);
        let held = &plan.targets[0].not_admitted[0];
        assert_eq!(held.reason, HeldReason::ResourceConflict);
        assert!(held.detail.contains("worktree/neomacs"), "{}", held.detail);
        assert_eq!(plan.targets[0].ready[0].workspace_name, "neomacs", "the token is the workspace name");
    }

    #[test]
    fn a_running_run_conflicts_with_a_leaf_in_its_scope() {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.7", &["crates/x/a.rs"], &[])]),
        )]);
        let mut running = run_fact("0123456789abcdef01234567", State::Executing, "c", "id-1.1");
        running.terminal = Some("t1".into());
        let facts = Facts {
            live: BTreeMap::from([("t1".to_string(), true)]),
            repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
            ..facts_of(vec![running])
        };
        let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 4, Some(1))));
        assert_eq!(plan.admitted(), 0, "the running run holds the scope");
        let held = &plan.targets[0].not_admitted[0];
        assert_eq!(held.reason, HeldReason::WriteDomainConflict);
        let conflict = held.conflict.as_ref().expect("conflict");
        assert!(conflict.detail().contains("0123456789abcdef01234567"), "{}", conflict.detail());
    }

    #[test]
    fn startup_reconciles_first() {
        let (targets, graphs, sampled) = homes();
        let facts = Facts { startup_reconciled: false, ..facts_of(Vec::new()) };
        let plan = derive(&targets, &facts, &graphs, &sampled);
        assert_eq!(plan.admitted(), 0, "no leaf is admitted before the startup reconcile");
        assert_eq!(plan.targets[0].not_admitted.len(), 3, "every ready leaf is held");
        for held in &plan.targets[0].not_admitted {
            assert_eq!(held.reason, HeldReason::StartupReconcilePending);
        }
        let refusal = plan.targets[0].refusal.as_ref().expect("the target refuses");
        assert_eq!(refusal.kind, KIND_STARTUP);
        assert!(refusal.message.contains("startup reconcile"), "{}", refusal.message);
    }

    #[test]
    fn a_failed_sample_refuses_growth_for_every_leaf() {
        let (targets, graphs, _) = homes();
        let failure = Err(sample::unavailable("the probe on buildbox failed with exit status 127"));
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &failure);
        assert_eq!(plan.admitted(), 0);
        assert_eq!(plan.targets[0].not_admitted.len(), 3);
        assert!(plan.targets[0].not_admitted.iter().all(|held| held.reason == HeldReason::SampleUnavailable));
        assert!(plan.targets[0].capacity.is_none());
        assert!(plan.targets[0].not_admitted[0].detail.contains("buildbox"), "the failure is named");
    }

    #[test]
    fn an_unaccepted_change_holds_every_leaf() {
        let (targets, _, sampled) = homes();
        let graphs = BTreeMap::from([(
            "c".to_string(),
            Ok(GraphFacts {
                leaves: vec![leaf("1.1", &["a.rs"], &[])],
                accepted: Err(RpcError::new(graph::KIND_UNACCEPTED, "change c is not accepted: no delta", "fix it")),
            }),
        )]);
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &sampled);
        assert_eq!(plan.admitted(), 0);
        assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::ArtifactsNotAccepted);
        assert_eq!(plan.targets[0].refusal.as_ref().expect("refusal").kind, graph::KIND_UNACCEPTED);
    }

    #[test]
    fn a_freed_slot_is_refilled_without_waiting() {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.9", &["z.rs"], &[])]),
        )]);
        let window_two = Ok(sample(4_096, 0.1, 4, Some(1)));
        let busy = Facts {
            live: BTreeMap::from([("t1".to_string(), true)]),
            repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
            ..facts_of(vec![run_fact("0123456789abcdef01234567", State::Executing, "c", "id-1.9")])
        };
        let first = derive(&targets, &busy, &graphs, &window_two);
        assert_eq!(first.admitted(), 1, "a window of two has one slot beside the running worker");
        assert_eq!(first.targets[0].ready[0].leaf, "id-1.1", "and the slot goes to the next leaf");
        let freed = Facts {
            repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
            ..facts_of(vec![run_fact("0123456789abcdef01234567", State::Terminated, "c", "id-1.9")])
        };
        let second = derive(&targets, &freed, &graphs, &Ok(sample(4_096, 0.1, 4, Some(0))));
        assert_eq!(second.admitted(), 2, "both slots refill on the next pass, with no wait for any round");
        assert!(second.targets[0].not_admitted.is_empty(), "nothing is left waiting on the round that finished");
    }

    #[test]
    fn reclaim_and_person_sets_are_read_from_the_records() {
        let facts = facts_of(vec![
            run_fact("a", State::Verified, "c", "id-1.1"),
            run_fact("b", State::NeedsHuman, "c", "id-1.2"),
            run_fact("c", State::Executing, "c", "id-1.3"),
        ]);
        let plan = derive(
            &[target("c")],
            &facts,
            &BTreeMap::from([("c".to_string(), source(vec![]))]),
            &Ok(sample(8_192, 0.1, 4, Some(0))),
        );
        assert_eq!(plan.reclaim.iter().map(|reap| reap.run_id.as_str()).collect::<Vec<_>>(), vec!["a"]);
        assert_eq!(plan.awaiting_a_person.len(), 1);
        assert_eq!(plan.awaiting_a_person[0].run_id, "b");
        assert_eq!(plan.runs.len(), 3, "every non-terminal run is named");
    }

    #[test]
    fn the_same_facts_produce_the_same_plan() {
        let (targets, graphs, sampled) = homes();
        let facts = facts_of(Vec::new());
        let first = derive(&targets, &facts, &graphs, &sampled);
        let second = derive(&targets, &facts, &graphs, &sampled);
        assert_eq!(first, second);
        assert_eq!(
            serde_json::to_vec(&first).expect("serializes"),
            serde_json::to_vec(&second).expect("serializes"),
            "byte for byte, including the order"
        );
    }

    #[test]
    fn the_order_is_longest_ready_then_change_then_leaf() {
        let targets = vec![target("b"), target("a")];
        let graphs = BTreeMap::from([
            ("a".to_string(), source(vec![leaf("1.1", &["a1.rs"], &[]), leaf("1.2", &["a2.rs"], &[])])),
            ("b".to_string(), source(vec![leaf("1.1", &["b1.rs"], &[])])),
        ]);
        let facts = Facts {
            ready_since: BTreeMap::from([
                (("a".to_string(), "id-1.2".to_string()), 500),
                (("b".to_string(), "id-1.1".to_string()), 900),
            ]),
            ..facts_of(Vec::new())
        };
        let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 4, Some(0))));
        let mut rows: Vec<(u32, String, String)> = plan
            .targets
            .iter()
            .flat_map(|target| {
                target.ready.iter().map(|admission| (admission.slot, admission.change.clone(), admission.leaf.clone()))
            })
            .collect();
        rows.sort();
        let order: Vec<(String, String)> = rows.into_iter().map(|(_, change, leaf)| (change, leaf)).collect();
        assert_eq!(
            order,
            vec![("a".to_string(), "id-1.2".to_string()), ("b".to_string(), "id-1.1".to_string())],
            "the leaf seen ready longest goes first"
        );
        let ties = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 4, Some(0))));
        let mut tied_rows: Vec<(u32, String, String)> = ties
            .targets
            .iter()
            .flat_map(|target| {
                target.ready.iter().map(|admission| (admission.slot, admission.change.clone(), admission.leaf.clone()))
            })
            .collect();
        tied_rows.sort();
        let tied: Vec<(String, String)> = tied_rows.into_iter().map(|(_, change, leaf)| (change, leaf)).collect();
        assert_eq!(
            tied,
            vec![("a".to_string(), "id-1.1".to_string()), ("a".to_string(), "id-1.2".to_string())],
            "with every leaf new, change then leaf id decides"
        );
    }

    #[test]
    fn wakeup_loss_and_duplication() {
        let (targets, graphs, sampled) = homes();
        let scheduler = Scheduler::default();
        scheduler.wake();
        scheduler.wake();
        let pass = scheduler.take().expect("a pass is due");
        assert!(!pass.safety_net, "a pending wake makes this a wake pass");
        assert!(scheduler.take().is_none(), "no second pass runs beside the first");
        let facts = facts_of(Vec::new());
        let admitted = derive(&targets, &facts, &graphs, &sampled);
        scheduler.end(pass, &admitted);
        assert_eq!(scheduler.counters().admissions, 2, "two wakes produced one pass and its admissions");

        scheduler.wake();
        let again = scheduler.take().expect("the wake after the pass is not lost");
        assert!(!again.safety_net);
        let duplicate = derive(&targets, &facts, &graphs, &sampled);
        assert_eq!(duplicate, admitted, "the same records and sample produce the same plan");
        scheduler.end(again, &duplicate);

        let net = scheduler.take().expect("the safety net takes a pass when nothing woke it");
        assert!(net.safety_net, "a pass with no pending wake is a safety-net pass");
        let missed = derive(&targets, &facts, &graphs, &sampled);
        assert_eq!(missed, admitted, "a missed wake changes no outcome: the next pass decides the same");
        scheduler.end(net, &missed);
        assert_eq!(scheduler.counters().safety_net_admissions, 2, "and the net says so when it admits");
    }

    #[test]
    fn the_safety_net_counts_only_what_the_events_missed() {
        let (targets, graphs, sampled) = homes();
        let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &sampled);
        let scheduler = Scheduler::default();
        scheduler.wake();
        let woke = scheduler.take().expect("a pass");
        scheduler.end(woke, &plan);
        assert_eq!(scheduler.counters().safety_net_admissions, 0, "a wake pass is not a missed wake");
        let net = scheduler.take().expect("a safety-net pass");
        assert!(net.safety_net);
        scheduler.end(net, &plan);
        assert_eq!(scheduler.counters().safety_net_admissions, 2, "a net pass that admits is counted");
        assert_eq!(scheduler.counters().passes, 2);

        let nothing = Plan::default();
        let capped = Scheduler::default();
        let quiet = capped.take().expect("a pass");
        capped.end(quiet, &nothing);
        assert_eq!(capped.counters().safety_net_admissions, 0, "a net pass that admits nothing is not counted");
    }

    #[test]
    fn ready_since_is_remembered_and_forgotten() {
        let (targets, graphs, sampled) = homes();
        let scheduler = Scheduler::default();
        let first = derive(&targets, &facts_of(Vec::new()), &graphs, &sampled);
        scheduler.observe(1_000, &first);
        assert_eq!(scheduler.ready_since().len(), 3, "three startable leaves are remembered");
        let later = derive(&targets, &Facts { now_ms: 5_000, ..facts_of(Vec::new()) }, &graphs, &sampled);
        scheduler.observe(5_000, &later);
        assert!(scheduler.ready_since().values().all(|seen| *seen == 1_000), "a leaf seen before keeps its first time");
        let blocked = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["a.rs"], &[])]))]);
        let smaller = derive(&targets, &facts_of(Vec::new()), &blocked, &sampled);
        scheduler.observe(9_000, &smaller);
        assert_eq!(scheduler.ready_since().len(), 1, "a leaf that is no longer startable is forgotten");
    }

    #[tokio::test]
    async fn scheduler_writes_nothing() {
        use crate::orchestration::DIR;
        let root = crate::test_tmp().join(format!("hc-admission-writes-{}", crate::platform::random_hex()));
        let paths = crate::paths::Paths {
            state: root.join("state"),
            config: root.join("config.toml"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
        };
        paths.create_dirs().expect("state dirs");
        let core = crate::runtime::Core::start(
            crate::paths::Paths {
                state: root.join("state"),
                config: root.join("config.toml"),
                socket: root.join("run/core.sock"),
                holder_socket: root.join("run/core.holder.sock"),
            },
            crate::api::CoreInfo { id: "test".into(), name: "test".into() },
        )
        .expect("core starts");
        let state_dir = core.paths.state.clone();
        {
            let mut st = core.lock();
            let repository = st.orchestration.workspaces.register_repository(&root, 1_000);
            if let Ok(repo) = repository {
                let _ = repo;
            }
            st.orchestration.workspaces.mark_dirty();
            st.orchestration.runs.put(sample_run("c", "id-1.9")).expect("a run record");
            core.save(&st);
        }
        core.flush_saved().await.expect("the records are on disk");
        let files = ["runs.json", "workspaces.json", "leases.json"].map(|name| (name, state_dir.join(DIR).join(name)));
        let before: Vec<Option<Vec<u8>>> = files.iter().map(|(_, path)| std::fs::read(path).ok()).collect();
        let document = serde_json::json!({
            "change": "c",
            "graph": {"nodes": [
                {"id": "id-1.1", "position": "1.1", "title": "A", "role": "leaf", "state": "TODO",
                 "files": ["a.rs"], "entry": {"ready": true, "blockedBy": []},
                 "delivery": {"delivered": false, "closed": false, "cancelled": false}},
                {"id": "id-1.9", "position": "1.9", "title": "Z", "role": "leaf", "state": "TODO",
                 "files": ["z.rs"], "entry": {"ready": true, "blockedBy": []},
                 "delivery": {"delivered": false, "closed": false, "cancelled": false}}
            ], "diagnostics": []}
        })
        .to_string();
        let runner = move |_: &std::path::Path, args: &[&str]| graph::Run {
            command: args.join(" "),
            status: Some(0),
            stdout: if args.first() == Some(&"validate") {
                r#"{"items":[{"id":"c","valid":true,"issues":[]}]}"#.to_string()
            } else {
                document.clone()
            },
            stderr: String::new(),
        };
        let scheduler = Scheduler::default();
        let plan = pass(
            &core,
            &[Target { repo_id: "repo1".into(), checkout: root.clone(), change: "c".into() }],
            &runner,
            |terminals, _now_ms| Ok(sample(8_192, 0.1, 4, Some(terminals))),
            &scheduler,
        );
        assert_eq!(plan.admitted(), 1, "the pass decided an admission");
        let after: Vec<Option<Vec<u8>>> = files.iter().map(|(_, path)| std::fs::read(path).ok()).collect();
        assert_eq!(before, after, "the pass wrote no run, workspace, or lease record (I15)");
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    fn sample_run(change: &str, leaf: &str) -> crate::orchestration::run::Run {
        use crate::orchestration::run::{ReclaimPolicy, Run, Survival, TaskRef};
        Run {
            run_id: "0123456789abcdef01234567".into(),
            attempt: 1,
            state: State::Executing,
            parked_from: None,
            park_reason: None,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            panel: crate::orchestration::run::Panel::NoPanel,
            role: "worker".into(),
            task: TaskRef { change: change.into(), leaf: leaf.into() },
            acceptance: Vec::new(),
            machine: None,
            terminal: Some("t1".into()),
            workspace_id: None,
            lease_id: None,
            evidence: Default::default(),
            report: Default::default(),
            last_exit: Default::default(),
            outcome: None,
            created_ms: 1_000,
            updated_ms: 1_000,
            history: Vec::new(),
        }
    }
}
