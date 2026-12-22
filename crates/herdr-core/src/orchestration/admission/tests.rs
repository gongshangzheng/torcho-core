use super::*;

use crate::orchestration::core_sm::NodeState;
use crate::orchestration::graph::{Entry, GraphFacts, Leaf};
use crate::orchestration::run::{ClaimScope, ClaimSnapshot, TaskKey, with_lock};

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

fn run_fact(id: &str, state: NodeState, change: &str, leaf: &str) -> RunFact {
    RunFact {
        run_id: id.into(),
        agent_uuid: id.into(),
        attempt: 1,
        state,
        change: change.into(),
        leaf: leaf.into(),
        key: TaskKey::OpenSpec(change.into(), leaf.into()),
        repo_id: None,
        claim: ClaimSnapshot::whole_repository(Vec::new(), Vec::new()),
        claims: Vec::new(),
        terminal: Some("t1".into()),
        machine: None,
        workspace: Some("w1".into()),
        cause: None,
    }
}

fn frozen(files: &[&str], resources: &[&str], position: &str) -> ClaimSnapshot {
    ClaimSnapshot {
        scope: ClaimScope::Proven,
        files: files.iter().map(|f| f.to_string()).collect(),
        resources: resources.iter().map(|r| r.to_string()).collect(),
        position: Some(position.into()),
    }
}

fn direct_candidate(task_id: &str, files: &[&str], resources: &[&str], since: u64) -> DirectCandidate {
    DirectCandidate {
        repo_id: "repo1".into(),
        task_id: task_id.into(),
        claim: frozen(files, resources, task_id),
        ready_since: since,
        workspace_name: format!("run-{task_id}"),
    }
}

fn sample(available_mb: u64, load1: f64, load5: f64, cpus: u32, terminals: Option<u32>) -> Sample {
    sample_with_cpu(available_mb, load1, load5, cpus, 100, terminals)
}

fn sample_with_cpu(
    available_mb: u64,
    load1: f64,
    load5: f64,
    cpus: u32,
    cpu_free_percent: u8,
    terminals: Option<u32>,
) -> Sample {
    Sample {
        host: None,
        load1,
        load5,
        cpus,
        available_bytes: available_mb << 20,
        cpu_free_percent,
        live_run_terminals: terminals,
        sampled_ms: 1_000,
    }
}

fn derive(targets: &[Target], facts: &Facts, graphs: &Graphs, sampled: &Result<Sample, RpcError>) -> Plan {
    with_lock(|| plan(targets, facts, graphs, &[], sampled))
}

fn derive_direct(
    targets: &[Target],
    facts: &Facts,
    graphs: &Graphs,
    direct: &[DirectCandidate],
    sampled: &Result<Sample, RpcError>,
) -> Plan {
    with_lock(|| plan(targets, facts, graphs, direct, sampled))
}

type Homes = (Vec<Target>, BTreeMap<String, Result<GraphFacts, RpcError>>, Result<Sample, RpcError>);

fn homes() -> Homes {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.3", &["c.rs"], &[])]),
    )]);
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));
    (targets, graphs, sampled)
}

#[test]
fn window_follows_memory() {
    let plenty = capacity(&sample(8_192, 0.5, 0.5, 8, Some(0)), 0);
    assert_eq!(plenty.window, 6, "8 GiB minus the 2 GiB floor is six 1 GiB workers");
    let tight = capacity(&sample(2_512, 0.5, 0.5, 8, Some(0)), 0);
    assert_eq!(tight.window, 0, "below the floor plus one reserve is no room");
    let recorded = capacity(&sample(8_192, 0.5, 0.5, 8, Some(1)), 3);
    assert_eq!(recorded.slots_in_use, 3, "the larger of the recorded and the sampled occupancy");
}

#[test]
fn window_follows_remaining_cpu() {
    let full = capacity(&sample_with_cpu(8_192, 0.1, 0.1, 4, 100, Some(0)), 0);
    assert_eq!(full.window, 3, "4 CPUs at 100% free keep a 10% floor and fit three 1000 millicore workers");
    let one = capacity(&sample_with_cpu(8_192, 0.1, 0.1, 4, 35, Some(0)), 0);
    assert_eq!(one.window, 1, "1400 free millicores past the 400 floor leaves one worker");
    let floor = capacity(&sample_with_cpu(8_192, 0.1, 0.1, 4, 10, Some(0)), 0);
    assert_eq!(floor.window, 0, "at the 10 percent CPU floor no worker fits");
    let capped_by_cpu = capacity(&sample_with_cpu(8_192, 0.1, 0.1, 4, 60, Some(0)), 0);
    assert_eq!(capped_by_cpu.window, 2, "memory has six slots but CPU leaves two workers");
}

#[test]
fn high_load_is_observation_only() {
    for load in [0.1, 10.0, 55.0, 100.0] {
        let capacity = capacity(&sample(8_192, load, load, 4, Some(0)), 0);
        assert_eq!(capacity.window, 3, "load {load} on 4 CPUs does not shrink the resource window");
        assert_eq!(capacity.load1, load);
        let json = serde_json::to_string(&capacity).expect("serializes");
        assert!(!json.contains("load_limited"), "{json}");
    }
}

#[test]
fn a_high_load_host_with_resource_room_still_admits() {
    let (targets, graphs, _) = homes();
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 55.0, 55.0, 4, Some(0))));
    assert_eq!(plan.admitted(), 3, "load 55 on 4 CPUs does not hold ready leaves with resource room");
    assert!(plan.targets[0].not_admitted.is_empty(), "{:?}", plan.targets[0].not_admitted);
}

#[test]
fn low_memory_holds_with_resource_pressure() {
    let (targets, graphs, _) = homes();
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(2_048, 55.0, 55.0, 4, Some(0))));
    assert_eq!(plan.admitted(), 0);
    let held = &plan.targets[0].not_admitted;
    assert_eq!(held.len(), 3);
    for held in held {
        assert_eq!(held.reason, HeldReason::ResourcePressure);
        assert!(
            held.detail.contains("2048 MiB floor") && held.detail.contains("1024 MiB worker reserve"),
            "{}",
            held.detail
        );
        assert!(!held.detail.contains("load") && !held.detail.contains("ceiling"), "{}", held.detail);
    }
}

#[test]
fn cpu_at_the_safety_floor_holds_with_resource_pressure() {
    let (targets, graphs, _) = homes();
    let plan =
        derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample_with_cpu(8_192, 55.0, 55.0, 4, 10, Some(0))));
    assert_eq!(plan.admitted(), 0);
    let held = &plan.targets[0].not_admitted;
    assert_eq!(held.len(), 3);
    for held in held {
        assert_eq!(held.reason, HeldReason::ResourcePressure);
        assert!(held.detail.contains("CPU floor") && held.detail.contains("1000 millicore"), "{}", held.detail);
        assert!(!held.detail.contains("load") && !held.detail.contains("ceiling"), "{}", held.detail);
    }
}

#[test]
fn recorded_occupancy_is_reported_but_not_deducted() {
    let recorded = capacity(&sample(8_192, 0.1, 0.1, 8, Some(2)), 1);
    assert_eq!(recorded.slots_in_use, 2, "a live terminal the records missed is reported");
    assert_eq!(recorded.window, 6, "the reported occupancy is not deducted from the window");
    let fewer = capacity(&sample(8_192, 0.1, 0.1, 8, Some(0)), 2);
    assert_eq!(fewer.slots_in_use, 2, "a record the sample cannot see is still reported");
    assert_eq!(fewer.window, 6, "recorded occupancy neither adds nor removes slots");
}

#[test]
fn existing_runs_do_not_reduce_the_window() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.3", &["c.rs"], &[])]),
    )]);
    let runs: Vec<RunFact> = ["a", "b"]
        .into_iter()
        .map(|id| {
            let mut run = run_fact(id, NodeState::Active, "other", "id-9.9");
            run.repo_id = Some("repo2".into());
            run.terminal = Some(format!("t-{id}"));
            run
        })
        .collect();
    let facts =
        Facts { live: BTreeMap::from([("t-a".to_string(), true), ("t-b".to_string(), true)]), ..facts_of(runs) };
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(4_096, 0.1, 0.1, 4, Some(2))));
    let capacity = plan.targets[0].capacity.as_ref().expect("capacity is reported");
    assert_eq!(capacity.slots_in_use, 2, "existing runs are reported as occupancy");
    assert_eq!(capacity.window, 2, "remaining resources estimate two more workers");
    assert_eq!(plan.admitted(), 2, "both estimated slots are usable beside the two existing runs");
    assert_eq!(plan.targets[0].not_admitted.len(), 1);
    assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::WindowFull);
}

#[test]
fn five_ready_candidates_fill_a_five_slot_window_in_one_pass() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.3", &["c.rs"], &[])]),
    )]);
    let direct =
        vec![direct_candidate("alpha", &["x.rs"], &[], 1_000), direct_candidate("beta", &["y.rs"], &[], 1_000)];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 8, Some(0)));
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &sampled);
    assert_eq!(plan.targets[0].capacity.as_ref().expect("capacity").window, 6);
    assert_eq!(plan.admitted(), 5, "all five ready candidates fit the estimated window");
    assert_eq!(plan.held(), 0, "{plan:?}");
    assert_eq!(
        admitted_keys(&plan),
        vec![
            (TaskKey::OpenSpec("c".into(), "id-1.1".into()), 0),
            (TaskKey::OpenSpec("c".into(), "id-1.2".into()), 1),
            (TaskKey::OpenSpec("c".into(), "id-1.3".into()), 2),
            (TaskKey::Direct("alpha".into()), 3),
            (TaskKey::Direct("beta".into()), 4),
        ]
    );
    let json = serde_json::to_string(&plan).expect("serializes");
    assert!(!json.contains("capped"), "{json}");
}

#[test]
fn a_shrinking_window_never_revokes_a_reservation() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.9", &["z.rs"], &[])]),
    )]);
    let mut holder = run_fact("0123456789abcdef01234567", NodeState::Pending, "c", "id-1.9");
    holder.claim = frozen(&["z.rs"], &[], "1.9");
    let facts = facts_of(vec![holder]);
    let shrunk = derive(&targets, &facts, &graphs, &Ok(sample(2_512, 0.1, 0.1, 4, Some(0))));
    assert_eq!(shrunk.admitted(), 0, "a window of zero admits nothing");
    assert_eq!(shrunk.runs.len(), 1, "and revokes nothing: the admitted run is still recorded in the plan");
    assert_eq!(shrunk.runs[0].state, NodeState::Pending);
    let held = &shrunk.targets[0].not_admitted;
    assert_eq!(held[0].reason, HeldReason::ResourcePressure);
    let grown = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    assert_eq!(grown.admitted(), 2, "with room again, the pass admits");
}

#[test]
fn a_window_full_holds_the_rest_without_a_per_pass_cap() {
    let (targets, graphs, _) = homes();
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(3_072, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 1, "a memory window of one admits one");
    let held = &plan.targets[0].not_admitted;
    assert_eq!(held.len(), 2);
    for held in held {
        assert_eq!(held.reason, HeldReason::WindowFull);
        assert!(held.detail.contains("window of 1"), "{}", held.detail);
    }
}

#[test]
fn a_write_domain_conflict_holds_the_later_leaf() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
    )]);
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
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
fn two_unscoped_leaves_admit_in_one_plan() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &[], &[]), leaf("1.2", &[], &[])]))]);
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 2, "leaves without :FILES: claim no write domain: {plan:?}");
    for admission in &plan.targets[0].ready {
        assert_eq!(admission.claim.scope, ClaimScope::Unscoped);
        assert!(admission.claim.files.is_empty());
    }
}

#[test]
fn an_unscoped_leaf_conflicts_with_no_proven_scope() {
    let targets = vec![target("c")];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));
    let unscoped_then_proven =
        BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &[], &[]), leaf("1.2", &["crates/x/**"], &[])]))]);
    let plan = derive(&targets, &facts_of(Vec::new()), &unscoped_then_proven, &sampled);
    assert_eq!(plan.admitted(), 2, "an unscoped leaf does not conflict with a later proven leaf: {plan:?}");
    let proven_then_unscoped =
        BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.2", &[], &[])]))]);
    let plan = derive(&targets, &facts_of(Vec::new()), &proven_then_unscoped, &sampled);
    assert_eq!(plan.admitted(), 2, "a proven leaf does not conflict with a later unscoped one: {plan:?}");

    let mut running = run_fact("0123456789abcdef01234567", NodeState::Active, "c", "id-1.1");
    running.terminal = Some("t1".into());
    running.repo_id = Some("repo1".into());
    running.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![running])
    };
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.7", &[], &[])]))]);
    let plan = derive(&targets, &facts, &graphs, &sampled);
    assert_eq!(plan.admitted(), 1, "a running proven run does not hold an unscoped leaf: {plan:?}");
}

#[test]
fn an_unscoped_leaf_still_conflicts_on_a_shared_resource() {
    let targets = vec![target("c")];
    let graphs =
        BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &[], &["gpu"]), leaf("1.2", &[], &["gpu"])]))]);
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 1, "resource tokens serialize unscoped leaves");
    assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::ResourceConflict);
}

#[test]
fn a_resource_conflict_holds_the_later_leaf() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &["worktree/neomacs"]), leaf("1.2", &["b.rs"], &["worktree/neomacs"])]),
    )]);
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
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
    let mut running = run_fact("0123456789abcdef01234567", NodeState::Active, "c", "id-1.1");
    running.terminal = Some("t1".into());
    running.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![running])
    };
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    assert_eq!(plan.admitted(), 0, "the running run holds the scope");
    let held = &plan.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteDomainConflict);
    let conflict = held.conflict.as_ref().expect("conflict");
    assert!(conflict.detail().contains("0123456789abcdef01234567"), "{}", conflict.detail());
}

#[test]
fn finished_runs_hold_neither_the_key_nor_the_write_domain() {
    for state in [NodeState::Verifying, NodeState::Completed, NodeState::Completed] {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["frontend/src/a.ts"], &[]), leaf("1.2", &["frontend/src/b.ts"], &[])]),
        )]);
        let mut finished = run_fact("finished1", state, "c", "id-1.1");
        finished.repo_id = Some("repo1".into());
        finished.claim = frozen(&["frontend/src/**"], &[], "1.1");
        let plan = derive(&targets, &facts_of(vec![finished]), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 2, "{state:?}: both leaves admit");
        assert_eq!(
            plan.targets[0].ready.iter().map(|admission| admission.leaf.as_str()).collect::<Vec<_>>(),
            vec!["id-1.1", "id-1.2"],
            "{state:?}: the finished run neither holds its own key nor conflicts with an overlapping leaf"
        );
        assert!(plan.targets[0].not_admitted.is_empty(), "{state:?}: {:?}", plan.targets[0].not_admitted);
    }
}

#[test]
fn live_and_parked_runs_still_hold_their_key_and_write_domain() {
    for state in [NodeState::Active, NodeState::Waiting, NodeState::Waiting] {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["frontend/src/a.ts"], &[]), leaf("1.2", &["other/b.rs"], &[])]),
        )]);
        let mut holder = run_fact("holder1", state, "c", "id-1.1");
        holder.repo_id = Some("repo1".into());
        holder.claim = frozen(&["other/b.rs"], &[], "1.1");
        let plan = derive(&targets, &facts_of(vec![holder]), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 0, "{state:?}: the holder blocks admission");
        assert_eq!(
            plan.targets[0].not_admitted.len(),
            1,
            "{state:?}: the same-key leaf is skipped while only the domain conflict is listed: {:?}",
            plan.targets[0].not_admitted
        );
        assert_eq!(plan.targets[0].not_admitted[0].leaf, "id-1.2", "{state:?}");
        assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::WriteDomainConflict, "{state:?}");
    }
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
    let window_two = Ok(sample(4_096, 0.1, 0.1, 4, Some(1)));
    let mut holder = run_fact("0123456789abcdef01234567", NodeState::Active, "c", "id-1.9");
    holder.claim = frozen(&["z.rs"], &[], "1.9");
    let busy = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![holder])
    };
    let first = derive(&targets, &busy, &graphs, &window_two);
    assert_eq!(first.admitted(), 2, "the window of two admits both candidates while the holder runs");
    assert_eq!(first.targets[0].capacity.as_ref().expect("capacity").slots_in_use, 1);
    assert_eq!(
        first.targets[0].ready.iter().map(|a| a.leaf.as_str()).collect::<Vec<_>>(),
        vec!["id-1.1", "id-1.2"],
        "the running holder's occupancy does not shrink the window"
    );
    let freed = Facts { repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]), ..facts_of(Vec::new()) };
    let second = derive(&targets, &freed, &graphs, &Ok(sample(4_096, 0.1, 0.1, 4, Some(0))));
    assert_eq!(second.admitted(), 2, "the next pass refills the same two slots with no wait for any round");
    let held = &second.targets[0].not_admitted;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].leaf, "id-1.9", "the freed holder's own leaf is eligible again");
    assert_eq!(held[0].reason, HeldReason::WindowFull);
}

#[test]
fn reclaim_and_person_sets_are_read_from_the_records() {
    let facts = facts_of(vec![
        run_fact("a", NodeState::Completed, "c", "id-1.1"),
        run_fact("b", NodeState::Waiting, "c", "id-1.2"),
        run_fact("c", NodeState::Active, "c", "id-1.3"),
        run_fact("d", NodeState::Completed, "c", "id-1.4"),
        run_fact("e", NodeState::Verifying, "c", "id-1.5"),
    ]);
    let plan = derive(
        &[target("c")],
        &facts,
        &BTreeMap::from([("c".to_string(), source(vec![]))]),
        &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))),
    );
    assert_eq!(
        plan.reclaim.iter().map(|reap| reap.run_id.as_str()).collect::<Vec<_>>(),
        vec!["e"],
        "verifying records stay listed for automatic completion even though they hold no claim"
    );
    assert_eq!(plan.awaiting_a_person.len(), 1);
    assert_eq!(plan.awaiting_a_person[0].run_id, "b");
    assert_eq!(plan.runs.len(), 5, "every non-terminal run is named");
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
            (TaskKey::OpenSpec("a".into(), "id-1.2".into()), 500),
            (TaskKey::OpenSpec("b".into(), "id-1.1".into()), 900),
        ]),
        ..facts_of(Vec::new())
    };
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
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
        vec![
            ("a".to_string(), "id-1.2".to_string()),
            ("b".to_string(), "id-1.1".to_string()),
            ("a".to_string(), "id-1.1".to_string()),
        ],
        "every ready leaf is admitted and the one seen ready longest goes first"
    );
    let ties = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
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
        vec![
            ("a".to_string(), "id-1.1".to_string()),
            ("a".to_string(), "id-1.2".to_string()),
            ("b".to_string(), "id-1.1".to_string()),
        ],
        "with every leaf new, change then leaf id decides"
    );
}

#[test]
fn plan_is_deterministic_without_scheduler() {
    let (targets, graphs, sampled) = homes();
    let facts = facts_of(Vec::new());
    let first = derive(&targets, &facts, &graphs, &sampled);
    let second = derive(&targets, &facts, &graphs, &sampled);
    assert_eq!(first, second, "on-demand admission plan is pure and deterministic (I23)");
}

#[tokio::test]
async fn plan_writes_nothing() {
    use crate::orchestration::DIR;
    let root = crate::test_tmp().join(format!("hc-admission-writes-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().expect("state dirs");
    let core = crate::runtime::Core::start(
        crate::paths::Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            state: root.join("state"),
            config: root.join("config.toml"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
        },
        crate::api::CoreInfo { id: "test".into(), name: "test".into() },
    )
    .expect("core starts");
    let state_dir = core.paths.state.clone();
    let common = crate::orchestration::git::common_dir(&root).await;
    {
        let mut st = core.lock();
        if let Ok(common) = common {
            let _ = st.orchestration.workspaces.register_repository_with_common_dir(&common, 1_000);
        }
        st.orchestration.workspaces.mark_dirty();
        crate::orchestration::run::test_add_run(
            &mut st.orchestration.core,
            sample_run("c", "id-1.9"),
            NodeState::Active,
        );
        core.save(&st);
    }
    core.flush_saved().await.expect("the records are on disk");
    let files = ["runs.json", "workspaces.json", "leases.json"].map(|name| (name, state_dir.join(DIR).join(name)));
    let before: Vec<Option<Vec<u8>>> = files.iter().map(|(_, path)| std::fs::read(path).ok()).collect();
    let document = serde_json::json!({
        "change": "c",
        "graph": {"sourceSha256": "fixture-sha256", "nodes": [
            {"id": "id-1.1", "position": "1.1", "title": "A", "role": "leaf", "state": "TODO",
             "files": ["a.rs"], "resources": [], "entry": {"ready": true, "blockedBy": []},
             "delivery": {"delivered": false, "closed": false, "cancelled": false}},
            {"id": "id-1.9", "position": "1.9", "title": "Z", "role": "leaf", "state": "TODO",
             "files": ["z.rs"], "resources": [], "entry": {"ready": true, "blockedBy": []},
             "delivery": {"delivered": false, "closed": false, "cancelled": false}}
        ], "diagnostics": []}
    })
    .to_string();
    let runner = move |checkout: &std::path::Path, invocation: &graph::Invocation| graph::Run {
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
    let read_target = graph::Target { checkout: &root, change: "c" };
    let source = graph::read(&read_target, &runner)
        .map(|leaves| graph::GraphFacts { leaves, accepted: graph::accepted(&read_target, &runner) });
    let graphs = BTreeMap::from([("c".to_string(), source)]);
    let plan = {
        let st = core.lock();
        let now_ms = 1_000;
        let facts = Facts::gather(
            &st,
            core.startup_reconciled(),
            now_ms,
            BTreeMap::new(),
            &crate::orchestration::authority::AuthorityStore::new(),
        );
        let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(facts.live_run_terminals())));
        plan(
            &[Target { repo_id: "repo1".into(), checkout: root.clone(), change: "c".into() }],
            &facts,
            &graphs,
            &[],
            &sampled,
        )
    };
    assert_eq!(plan.admitted(), 1, "the pass decided an admission");
    let after: Vec<Option<Vec<u8>>> = files.iter().map(|(_, path)| std::fs::read(path).ok()).collect();
    assert_eq!(before, after, "the pass wrote no run, workspace, or lease record (I15)");
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

fn sample_run(change: &str, leaf: &str) -> crate::orchestration::run::Run {
    use crate::orchestration::run::{ClaimScope, ClaimSnapshot, ReclaimPolicy, Run, Survival, TaskRef};
    Run {
        run_id: "0123456789abcdef01234567".into(),
        node_uuid: "node-0123456789abcdef01234567".into(),
        agent_uuid: "agent-0123456789abcdef01234567".into(),
        attempt: 1,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::openspec(change, leaf),
        acceptance: Vec::new(),
        machine: None,
        terminal: Some("t1".into()),
        workspace_id: None,
        repo_id: Some("repo1".into()),
        claim: Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["z.rs".into()],
            resources: Vec::new(),
            position: Some("1.9".into()),
        }),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        verify: None,
        report: Default::default(),
        last_exit: Default::default(),
        rounds: Vec::new(),
        chain: None,
        outcome: None,
        created_ms: 1_000,
        updated_ms: 1_000,
        history: Vec::new(),
    }
}

fn admitted_keys(plan: &Plan) -> Vec<(TaskKey, u32)> {
    let mut rows: Vec<(TaskKey, u32)> = plan
        .targets
        .iter()
        .flat_map(|target| target.ready.iter().map(|a| (a.key.clone(), a.slot)))
        .chain(plan.direct_ready.iter().map(|a| (a.key.clone(), a.slot)))
        .collect();
    rows.sort_by_key(|(_, slot)| *slot);
    rows
}

#[test]
fn mixed_sources_obey_source_order_and_window_full() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.2", &["b.rs"], &[]), leaf("1.1", &["a.rs"], &[]), leaf("1.3", &["d.rs"], &[])]),
    )]);
    let direct = vec![
        direct_candidate("zeta", &["z.rs"], &[], 1_000),
        direct_candidate("alpha", &["y.rs"], &[], 1_000),
        direct_candidate("mid", &["w.rs"], &[], 1_000),
    ];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &sampled);
    assert_eq!(plan.targets[0].capacity.as_ref().expect("capacity").window, 3);
    assert_eq!(
        admitted_keys(&plan),
        vec![
            (TaskKey::OpenSpec("c".into(), "id-1.1".into()), 0),
            (TaskKey::OpenSpec("c".into(), "id-1.2".into()), 1),
            (TaskKey::OpenSpec("c".into(), "id-1.3".into()), 2),
        ],
        "at the same instant graph leaves go first, by leaf id, and fill the whole window"
    );
    assert_eq!(plan.direct_not_admitted.len(), 3, "the three direct tasks exceed the window");
    assert!(
        plan.direct_not_admitted.iter().all(|held| held.reason == HeldReason::WindowFull),
        "candidates past the estimated window report window_full"
    );
    let json = serde_json::to_string(&plan).expect("serializes");
    assert!(!json.contains("capped"), "{json}");

    let earlier = vec![direct_candidate("zeta", &["z.rs"], &[], 500)];
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &earlier, &sampled);
    assert_eq!(
        admitted_keys(&plan)[0],
        (TaskKey::Direct("zeta".into()), 0),
        "the earliest ready task goes first whatever its source"
    );
}

#[test]
fn equal_identity_text_in_different_sources_both_admit() {
    let mut graph_leaf = leaf("1.1", &["a.rs"], &[]);
    graph_leaf.id = "check-readme".into();
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![graph_leaf]))]);
    let direct = vec![direct_candidate("check-readme", &["b.rs"], &[], 1_000)];
    let plan =
        derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 2, "the same text in two sources is two tasks: {plan:?}");
    assert_eq!(plan.direct_ready[0].change, "");
    assert_eq!(plan.direct_ready[0].leaf, "check-readme");
    assert_eq!(
        plan.direct_ready[0].claim.files,
        vec!["b.rs".to_string()],
        "the direct claim is frozen on the admission"
    );
    assert_eq!(
        plan.targets[0].ready[0].claim.files,
        vec!["a.rs".to_string()],
        "the graph claim is frozen on the admission"
    );
}

#[test]
fn holders_from_both_sources_arbitrate_against_both_candidate_sources() {
    let targets = vec![target("c")];
    let sample_ok = Ok(sample(8_192, 0.1, 0.1, 4, Some(1)));

    // A direct holder blocks a graph candidate in its scope, and on a shared resource.
    let mut direct_holder = run_fact("directrun1", NodeState::Active, "", "check-x");
    direct_holder.key = TaskKey::Direct("check-x".into());
    direct_holder.repo_id = Some("repo1".into());
    direct_holder.claim = frozen(&["crates/x/**"], &["worktree/docs"], "check-x");
    direct_holder.terminal = Some("t1".into());
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["crates/x/a.rs"], &[]),
            leaf("1.2", &["other.rs"], &["worktree/docs"]),
            leaf("1.3", &["free.rs"], &[]),
        ]),
    )]);
    let facts = facts_of(vec![direct_holder]);
    let plan = derive(&targets, &facts, &graphs, &sample_ok);
    assert_eq!(plan.admitted(), 1, "only the disjoint leaf admits: {plan:?}");
    let held = &plan.targets[0].not_admitted;
    assert_eq!(held.len(), 2);
    assert_eq!(held[0].reason, HeldReason::WriteDomainConflict);
    assert!(held[0].detail.contains("directrun1"), "{}", held[0].detail);
    assert_eq!(held[1].reason, HeldReason::ResourceConflict);
    assert!(held[1].detail.contains("worktree/docs"), "{}", held[1].detail);

    // A graph holder blocks a direct candidate.
    let mut graph_holder = run_fact("graphrun1", NodeState::Active, "c", "id-1.1");
    graph_holder.repo_id = Some("repo1".into());
    graph_holder.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = facts_of(vec![graph_holder]);
    let direct = vec![direct_candidate("check-x", &["crates/x/a.rs"], &[], 1_000)];
    let plan = derive_direct(&targets, &facts, &graphs, &direct, &sample_ok);
    assert_eq!(plan.direct_not_admitted.len(), 1);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::WriteDomainConflict);
    assert!(plan.direct_not_admitted[0].detail.contains("graphrun1"), "{}", plan.direct_not_admitted[0].detail);

    // The same holder in another repository blocks nobody.
    let mut foreign = run_fact("directrun2", NodeState::Active, "", "check-x");
    foreign.key = TaskKey::Direct("check-x".into());
    foreign.repo_id = Some("repo2".into());
    foreign.claim = frozen(&["crates/x/**"], &[], "check-x");
    let plan = derive_direct(&targets, &facts_of(vec![foreign]), &graphs, &direct, &sample_ok);
    assert_eq!(plan.admitted(), 3, "cross-repository claims never meet: {plan:?}");
}

#[test]
fn a_holder_keeps_its_frozen_claim_after_its_document_changes() {
    let targets = vec![target("c")];
    // The holder was admitted for crates/x/**; the document now says crates/y/**.
    let mut holder = run_fact("graphrun1", NodeState::Active, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["crates/y/**"], &[]),
            leaf("1.2", &["crates/x/a.rs"], &[]),
            leaf("1.3", &["crates/y/a.rs"], &[]),
        ]),
    )]);
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    let held: Vec<&Held> = plan.targets[0].not_admitted.iter().collect();
    assert_eq!(held.len(), 1, "only the leaf inside the frozen scope is held: {held:?}");
    assert_eq!(held[0].leaf, "id-1.2");
    assert!(held[0].detail.contains("graphrun1"), "{}", held[0].detail);
    assert_eq!(
        plan.targets[0].ready[0].leaf, "id-1.3",
        "the changed document does not extend the holder into crates/y"
    );
    for admission in &plan.targets[0].ready {
        assert_eq!(admission.repo_id, "repo1");
        assert!(!admission.claim.files.is_empty(), "graph admissions carry their frozen claim");
    }
}

#[test]
fn startup_and_sample_gates_hold_direct_candidates_too() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["a.rs"], &[])]))]);
    let direct = vec![direct_candidate("check-x", &["b.rs"], &[], 1_000)];

    let unreconciled = Facts { startup_reconciled: false, ..facts_of(Vec::new()) };
    let plan = derive_direct(&targets, &unreconciled, &graphs, &direct, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 0);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::StartupReconcilePending);

    let failure = Err(sample::unavailable("the probe failed"));
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &failure);
    assert_eq!(plan.admitted(), 0);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::SampleUnavailable);
    assert!(plan.direct_not_admitted[0].detail.contains("probe"), "{}", plan.direct_not_admitted[0].detail);
}

#[test]
fn chain_conflict_checks_the_whole_claim_union_and_names_the_step() {
    let first = frozen(&["src/a.rs"], &[], "one");
    let second = frozen(&["README.md"], &["shared-res"], "two");
    let fact = RunFact {
        run_id: "holderchain".into(),
        agent_uuid: "holderchain-agent".into(),
        attempt: 1,
        state: NodeState::Active,
        change: String::new(),
        leaf: "other".into(),
        key: TaskKey::Direct("other".into()),
        repo_id: Some("repo1".into()),
        claim: first.clone(),
        claims: vec![
            RunClaimFact {
                key: TaskKey::Direct("other".into()),
                leaf: "other".into(),
                position: "other".into(),
                claim: first,
            },
            RunClaimFact {
                key: TaskKey::Direct("holder-two".into()),
                leaf: "holder-two".into(),
                position: "holder-two".into(),
                claim: second,
            },
        ],
        terminal: Some("t1".into()),
        machine: None,
        workspace: Some("w1".into()),
        cause: None,
    };
    let facts = facts_of(vec![fact]);
    let steps = vec![
        ChainClaim {
            key: TaskKey::Direct("chain-one".into()),
            leaf: "chain-one".into(),
            position: "chain-one".into(),
            claim: frozen(&["src/b.rs"], &[], "chain-one"),
        },
        ChainClaim {
            key: TaskKey::Direct("chain-two".into()),
            leaf: "chain-two".into(),
            position: "chain-two".into(),
            claim: frozen(&["README.md"], &["shared-res"], "chain-two"),
        },
    ];
    let (index, conflict) = chain_conflict("repo1", &steps, &facts).expect("union conflict");
    assert_eq!(index, 1, "the second step intersects the holder's later claim");
    assert!(matches!(conflict.crash, graph::Crash::Resource { .. }), "{conflict:?}");
    assert_eq!(chain_active_key(&steps, &facts), None, "the chain's own keys are distinct from the holder's task keys");
    let mut colliding = steps;
    colliding[1].key = TaskKey::Direct("holder-two".into());
    assert_eq!(
        chain_active_key(&colliding, &facts),
        Some((1, "holderchain".into(), 1)),
        "a later step key already held by an active run is reported by index"
    );
    let overlapping = vec![
        ChainClaim {
            key: TaskKey::Direct("chain-one".into()),
            leaf: "chain-one".into(),
            position: "chain-one".into(),
            claim: frozen(&["shared.rs"], &[], "chain-one"),
        },
        ChainClaim {
            key: TaskKey::Direct("chain-two".into()),
            leaf: "chain-two".into(),
            position: "chain-two".into(),
            claim: frozen(&["shared.rs"], &[], "chain-two"),
        },
    ];
    assert!(
        chain_conflict("repo1", &overlapping, &facts_of(Vec::new())).is_none(),
        "claims overlapping inside one chain are allowed"
    );
}

#[test]
fn worktree_exclusivity_enforces_one_to_one_binding_and_read_only_escape() {
    let bind = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 1,
        state: WorktreeBindingState::Ready,
        current_holder_agent_uuid: None,
        candidate_agent_uuid: "agent-a",
        shared_write_domain: false,
        read_only: false,
    })
    .unwrap();
    assert_eq!(bind, ExclusivityDecision::BindAgentRequired);

    let same_holder = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 1,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-a",
        shared_write_domain: false,
        read_only: false,
    })
    .unwrap();
    assert_eq!(same_holder, ExclusivityDecision::SoleHolderMatched);

    let shared_conflict = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 2,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-b",
        shared_write_domain: true,
        read_only: false,
    })
    .unwrap_err();
    assert_eq!(shared_conflict.kind, KIND_HOLDER_CONFLICT);
    assert!(shared_conflict.message.contains("agent-a"));
    assert!(shared_conflict.message.contains("shared write domains"));

    let read_only = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 2,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-observer",
        shared_write_domain: false,
        read_only: true,
    })
    .unwrap();
    assert_eq!(read_only, ExclusivityDecision::ReadOnlyNoBinding);
}

#[test]
fn plan_scope_members_separates_parallel_worktrees_and_isolates_needs_authority() {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchTopology, ResolvedMember};
    use crate::orchestration::run::authority::KIND_NEEDS_AUTHORITY;

    let m_local = ResolvedMember {
        key: TaskKey::Direct("local-edit".into()),
        title: None,
        claim: Some(frozen(&["docs/a.md"], &[], "1")),
        topology: DispatchTopology::ParallelDisjointWorktrees,
    };
    let m_whole = ResolvedMember {
        key: TaskKey::Direct("whole-edit".into()),
        title: None,
        claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
        topology: DispatchTopology::ParallelDisjointWorktrees,
    };
    let scope = DispatchScope::TaskSet {
        topology: DispatchTopology::ParallelDisjointWorktrees,
        members: vec![m_local.clone(), m_whole.clone()],
        edges: Vec::new(),
    };

    let plan = plan_scope_members(
        &scope,
        &[
            ScopeMemberPlanInput {
                member: m_local.clone(),
                agent_uuid: "agent-1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
            ScopeMemberPlanInput {
                member: m_whole,
                agent_uuid: "agent-2".into(),
                worktree_uuid: "wt-2".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
        ],
    )
    .unwrap();

    assert_eq!(plan.admitted.len(), 1);
    assert_eq!(plan.admitted[0].key, TaskKey::Direct("local-edit".into()));
    assert_eq!(plan.admitted[0].claim, Some(frozen(&["docs/a.md"], &[], "1")));
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::BindAgentRequired);
    assert_eq!(plan.escalations.len(), 1);
    assert_eq!(plan.escalations[0].key, TaskKey::Direct("whole-edit".into()));
    assert_eq!(plan.escalations[0].hold.kind, KIND_NEEDS_AUTHORITY);

    let same_wt_err = plan_scope_members(
        &scope,
        &[
            ScopeMemberPlanInput {
                member: m_local.clone(),
                agent_uuid: "agent-1".into(),
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
            ScopeMemberPlanInput {
                member: m_local,
                agent_uuid: "agent-2".into(),
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
        ],
    )
    .unwrap_err();
    assert_eq!(same_wt_err.kind, KIND_HOLDER_CONFLICT);
}

#[test]
fn partial_scope_authority_isolates_allow_ask_and_deny_and_switches_roles_atomically() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, KIND_ATTENUATION_VIOLATION, KIND_NEEDS_AUTHORITY,
        KIND_PERMISSION_DENIED, PermissionGrant, PermissionRule, Principal,
    };
    use crate::orchestration::role_config::templates::builtin_templates;

    let arch = Principal::Agent("arch-1".into());
    let plan = Principal::Agent("plan-1".into());
    let exec = Principal::Agent("exec-1".into());
    let builtins = builtin_templates();

    let mut store = AuthorityStore::new();
    let arch_grant = PermissionGrant {
        grant_id: "g-arch".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: arch.clone(),
        domain: AuthorityDomain::ProjectAuthority,
        rules: builtins["Architect"].rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
        expires_at_ms: Some(10_000),
        budget_limit: Some(100),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: Some("Architect".into()),
        source: Some("builtin".into()),
        content_digest: None,
    };
    store.insert_root_grant(arch_grant).unwrap();

    let plan_grant = crate::orchestration::role_config::templates::expand_against_parent(
        &builtins["Planner"],
        store.grant("g-arch").unwrap(),
        "g-plan",
        plan.clone(),
        "crates",
        Some(8_000),
        Some(60),
        1_000,
    )
    .unwrap();
    store.issue_derived_grant(plan_grant, 1_000).unwrap();

    let exec_grant = crate::orchestration::role_config::templates::expand_against_parent(
        &builtins["Executor"],
        store.grant("g-plan").unwrap(),
        "g-exec",
        exec.clone(),
        "crates/herdr-core",
        Some(6_000),
        Some(20),
        1_000,
    )
    .unwrap();
    validate_admission_attenuation(&store, "g-plan", &exec_grant, 1_000).unwrap();
    store.issue_derived_grant(exec_grant, 1_000).unwrap();

    let outcomes = evaluate_partial_scope_authority(
        &store,
        &[
            PartialScopeMember {
                member_id: "m-allow",
                grantee: &plan,
                action: "code:write",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "m-ask",
                grantee: &plan,
                action: "worktree:merge_remove",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "m-deny",
                grantee: &plan,
                action: "git:push",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
        ],
        1_000,
    );
    assert!(matches!(&outcomes[0], MemberAuthorityOutcome::Admitted { member_id, .. } if member_id == "m-allow"));
    assert!(matches!(
        &outcomes[1],
        MemberAuthorityOutcome::AskHold { member_id, wait_reason, wait_owner, .. }
            if member_id == "m-ask" && wait_reason == KIND_NEEDS_AUTHORITY && *wait_owner == Some(arch.clone())
    ));
    assert!(matches!(
        &outcomes[2],
        MemberAuthorityOutcome::Denied { member_id, error_kind, .. }
            if member_id == "m-deny" && error_kind == KIND_PERMISSION_DENIED
    ));

    let bad_switch = switch_agent_role_atomic(
        &mut store,
        &RoleSwitchRequest {
            actor: &arch,
            target_agent: &plan,
            parent_grant_id: "g-arch",
            new_grant_id: "g-plan-bad",
            template: &builtins["Architect"],
            scope: "*",
            expires_at_ms: Some(10_000),
            budget_limit: Some(100),
            identity_prompt_override: None,
            worktree_uuid: Some("wt-1"),
            node_attempt: Some(2),
            now_ms: 1_100,
        },
    )
    .unwrap_err();
    assert_eq!(bad_switch.kind, KIND_ATTENUATION_VIOLATION);
    assert_eq!(store.grant("g-plan").unwrap().status, GrantStatus::Active);

    let receipt = switch_agent_role_atomic(
        &mut store,
        &RoleSwitchRequest {
            actor: &arch,
            target_agent: &plan,
            parent_grant_id: "g-arch",
            new_grant_id: "g-plan-verifier",
            template: &builtins["Verifier"],
            scope: "crates/herdr-core",
            expires_at_ms: Some(7_000),
            budget_limit: Some(30),
            identity_prompt_override: Some("切换到验收角色"),
            worktree_uuid: Some("wt-1"),
            node_attempt: Some(2),
            now_ms: 1_200,
        },
    )
    .unwrap();
    assert!(receipt.revoked_grants.contains(&"g-plan".into()));
    assert!(receipt.revoked_grants.contains(&"g-exec".into()));
    assert_eq!(store.grant("g-plan").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.grant("g-exec").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.grant("g-plan-verifier").unwrap().status, GrantStatus::Active);
    assert_eq!(receipt.worktree_uuid_preserved.as_deref(), Some("wt-1"));
    assert_eq!(receipt.node_attempt_preserved, Some(2));
    assert!(receipt.derived_prompt.contains("切换到验收角色"));
    assert!(receipt.derived_prompt.contains("VerificationPassed (crates/herdr-core)"));
}

// ---- batch admission (item 126, b1260103) ----

fn item(change: &str, leaf: &str, agent: &str, worktree: &str) -> BatchItem {
    BatchItem {
        key: TaskKey::OpenSpec(change.into(), leaf.into()),
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        read_only: false,
        planner: false,
        claim: None,
    }
}

fn direct_item(task_id: &str, agent: &str, worktree: &str) -> BatchItem {
    BatchItem {
        key: TaskKey::Direct(task_id.into()),
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        read_only: false,
        planner: false,
        claim: Some(frozen(&[&format!("{task_id}.rs")], &[], task_id)),
    }
}

fn holding(worktree: &str, state: WorktreeBindingState, holder: &str) -> WorktreeHolding {
    WorktreeHolding { worktree_uuid: worktree.into(), generation: 1, state, holder_agent_uuid: holder.into() }
}

fn derive_batch(
    items: &[BatchItem],
    graphs: &Graphs,
    facts: &Facts,
    holdings: &[WorktreeHolding],
    sampled: &Result<Sample, RpcError>,
) -> BatchPlan {
    with_lock(|| plan_batch(items, &[target("c")], facts, graphs, holdings, None, sampled))
}

fn batch_homes() -> Graphs {
    BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["a.rs"], &[]),
            leaf("1.2", &["b.rs"], &[]),
            leaf("1.3", &["c.rs"], &[]),
            leaf("1.4", &["d.rs"], &[]),
        ]),
    )])
}

fn roomy() -> Result<Sample, RpcError> {
    Ok(sample(8_192, 0.1, 0.1, 4, Some(0)))
}

#[test]
fn a_whole_batch_admits_with_slots_and_unselected_leaves_take_none() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.3", "agent-c", "wt-c")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted.len(), 2);
    assert_eq!(plan.admitted[0].admission.key, TaskKey::OpenSpec("c".into(), "id-1.1".into()));
    assert_eq!(plan.admitted[0].admission.slot, 0);
    assert_eq!(plan.admitted[1].admission.key, TaskKey::OpenSpec("c".into(), "id-1.3".into()));
    assert_eq!(plan.admitted[1].admission.slot, 1);
    for admitted in &plan.admitted {
        assert_eq!(admitted.exclusivity, ExclusivityDecision::BindAgentRequired);
    }
    // 1.2 and 1.4 are startable in the graph but unselected: no slot, no admission.
    assert!(
        plan.admitted.iter().all(|admitted| admitted.admission.leaf != "id-1.2" && admitted.admission.leaf != "id-1.4")
    );
}

#[test]
fn a_blocked_or_closed_or_missing_leaf_refuses_the_whole_batch_with_its_own_reason() {
    let mut graphs = batch_homes();
    let GraphFacts { leaves, .. } = graphs.get_mut("c").unwrap().as_mut().unwrap();
    leaves[1].entry.ready = false;
    leaves[1].entry.blocked_by =
        vec![crate::orchestration::graph::Blocker { dependency: "id-1.1".into(), reason: "must finish first".into() }];
    leaves[2].delivery.closed = true;

    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        item("c", "id-1.3", "agent-c", "wt-c"),
        item("c", "id-9.9", "agent-z", "wt-z"),
    ];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted(), "{plan:?}");
    assert!(plan.admitted.is_empty(), "a refused batch reserves nothing: {plan:?}");
    let reason_of =
        |key: &TaskKey| plan.held.iter().find(|held| held.key == *key).map(|held| (held.reason, held.detail.clone()));
    assert_eq!(reason_of(&TaskKey::OpenSpec("c".into(), "id-1.1".into())), None, "the ready leaf itself is not blamed");
    let blocked = reason_of(&TaskKey::OpenSpec("c".into(), "id-1.2".into())).expect("blocked leaf reported");
    assert_eq!(blocked.0, HeldReason::DependencyNotReady);
    assert!(blocked.1.contains("id-1.1"), "{}", blocked.1);
    let closed = reason_of(&TaskKey::OpenSpec("c".into(), "id-1.3".into())).expect("closed leaf reported");
    assert_eq!(closed.0, HeldReason::DependencyNotReady);
    assert!(closed.1.contains("closed"), "{}", closed.1);
    let missing = reason_of(&TaskKey::OpenSpec("c".into(), "id-9.9".into())).expect("missing leaf reported");
    assert_eq!(missing.0, HeldReason::DependencyNotReady);
    assert!(missing.1.contains("not in the graph"), "{}", missing.1);
}

#[test]
fn batch_write_domain_conflicts_name_the_sibling_holder_and_reserve_nothing() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
    )]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held.len(), 1);
    assert_eq!(plan.held[0].key, TaskKey::OpenSpec("c".into(), "id-1.2".into()));
    assert_eq!(plan.held[0].reason, HeldReason::WriteDomainConflict);
    let conflict = plan.held[0].conflict.as_ref().expect("conflict carried");
    assert_eq!(
        conflict.holder,
        crate::orchestration::graph::HeldBy::Leaf { leaf: "id-1.1".into(), position: "1.1".into() }
    );
    assert_eq!(plan.held[0].detail, conflict.detail());

    let holdings = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let both = vec![item("c", "id-1.1", "agent-new", "wt-leased"), item("c", "id-1.2", "agent-b", "wt-free")];
    let plan = derive_batch(&both, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, HeldReason> = plan.held.iter().map(|held| (held.key.clone(), held.reason)).collect();
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())], HeldReason::WorktreeExclusivity);
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())], HeldReason::WriteDomainConflict);
}

#[test]
fn batch_arbitrates_against_active_runs_for_write_domain_and_resource() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &["shared-cargo"]), leaf("1.2", &["crates/y/**"], &[])]),
    )]);
    let mut writer = run_fact("run-writer", NodeState::Active, "c", "id-old");
    writer.repo_id = Some("repo1".into());
    writer.claim = frozen(&["crates/y/**"], &[], "old");
    let mut cargo_holder = run_fact("run-cargo", NodeState::Pending, "c", "id-cargo");
    cargo_holder.repo_id = Some("repo1".into());
    cargo_holder.claim = frozen(&["zz.rs"], &["shared-cargo"], "cargo");
    let facts = facts_of(vec![writer, cargo_holder]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())].reason, HeldReason::ResourceConflict);
    assert!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())].detail.contains("shared-cargo"));
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].reason, HeldReason::WriteDomainConflict);
    assert!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].detail.contains("run-writer"));
}

#[test]
fn a_task_key_already_held_by_an_active_run_is_refused() {
    let graphs = batch_homes();
    let mut holder = run_fact("run-holder", NodeState::Pending, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["a.rs"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert_eq!(plan.held[0].reason, HeldReason::TaskKeyHeld);
    assert!(plan.held[0].detail.contains("run-holder"));
}

#[test]
fn a_task_selected_twice_is_refused_as_held_by_its_sibling() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.1", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held.len(), 1);
    assert_eq!(plan.held[0].reason, HeldReason::TaskKeyHeld);
    assert!(plan.held[0].detail.contains("selected twice"), "{}", plan.held[0].detail);
}

#[test]
fn the_whole_batch_must_fit_the_window_or_nothing_starts() {
    let graphs = batch_homes();
    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        item("c", "id-1.3", "agent-c", "wt-c"),
    ];
    let window_of_two = Ok(sample(4_096, 0.1, 0.1, 4, Some(0)));
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &window_of_two);
    assert_eq!(plan.capacity.as_ref().unwrap().window, 2);
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "no subset of two starts: {plan:?}");
    assert_eq!(plan.held.len(), 3, "every item is reported");
    for held in &plan.held {
        assert_eq!(held.reason, HeldReason::WindowFull);
        assert!(held.detail.contains("needs 3 slots"), "{}", held.detail);
        assert!(held.detail.contains("holds 2"), "{}", held.detail);
    }
    let shrunk = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &Ok(sample(512, 0.1, 0.1, 4, Some(0))));
    assert!(!shrunk.admitted());
    assert!(shrunk.admitted.is_empty(), "resource pressure must leave zero reservations: {shrunk:?}");
    assert_eq!(shrunk.held.len(), 3);
    assert!(shrunk.held.iter().all(|held| held.reason == HeldReason::ResourcePressure));

    let cpu_floor = derive_batch(
        &items,
        &graphs,
        &facts_of(Vec::new()),
        &[],
        &Ok(sample_with_cpu(8_192, 0.1, 0.1, 4, 10, Some(0))),
    );
    assert!(!cpu_floor.admitted());
    assert!(cpu_floor.admitted.is_empty(), "CPU pressure must leave zero reservations: {cpu_floor:?}");
    assert_eq!(cpu_floor.held.len(), 3);
    assert!(cpu_floor.held.iter().all(|held| held.reason == HeldReason::ResourcePressure));
}

#[test]
fn worktree_exclusivity_is_bidirectional_across_siblings_and_active_agents() {
    let graphs = batch_homes();

    // Two siblings, different agents, one worktree.
    let dup = vec![item("c", "id-1.1", "agent-a", "wt-same"), item("c", "id-1.2", "agent-b", "wt-same")];
    let plan = derive_batch(&dup, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    let held = &plan.held[0];
    assert_eq!(held.reason, HeldReason::WorktreeExclusivity);
    assert!(held.detail.contains("agent-a") && held.detail.contains("agent-b"), "{}", held.detail);

    // One agent, two worktrees.
    let split = vec![item("c", "id-1.1", "agent-a", "wt-1"), item("c", "id-1.2", "agent-a", "wt-2")];
    let plan = derive_batch(&split, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert!(
        plan.held
            .iter()
            .any(|held| held.reason == HeldReason::WorktreeExclusivity && held.detail.contains("two worktrees"))
    );

    // Same agent, same worktree across two batch items refuses with an explicit message.
    let same_pair = vec![item("c", "id-1.1", "agent-a", "wt-1"), item("c", "id-1.2", "agent-a", "wt-1")];
    let plan = derive_batch(&same_pair, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert!(
        plan.held
            .iter()
            .any(|held| held.reason == HeldReason::WorktreeExclusivity && held.detail.contains("same agent"))
    );

    // An active agent already holding a Leased worktree cannot bind a second worktree.
    let leased_owner = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let rebind = vec![item("c", "id-1.1", "agent-owner", "wt-other")];
    let plan = derive_batch(&rebind, &graphs, &facts_of(Vec::new()), &leased_owner, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held[0].reason, HeldReason::WorktreeExclusivity);
    assert!(plan.held[0].detail.contains("wt-leased"), "{}", plan.held[0].detail);

    // A Leased worktree held by a different active agent refuses; the same agent passes as sole holder.
    let holdings = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let against = vec![item("c", "id-1.1", "agent-new", "wt-leased"), item("c", "id-1.2", "agent-a", "wt-free")];
    let plan = derive_batch(&against, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "the sibling on the free worktree is not started alone");
    let refused = plan.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).unwrap();
    assert_eq!(refused.reason, HeldReason::WorktreeExclusivity);
    assert!(refused.detail.contains("agent-owner"), "{}", refused.detail);

    let sole = vec![item("c", "id-1.1", "agent-owner", "wt-leased")];
    let plan = derive_batch(&sole, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::SoleHolderMatched);

    // A Retained worktree still recording a holder requires BindAgent after release.
    let stale_holdings = vec![holding("wt-retained", WorktreeBindingState::Retained, "agent-stale")];
    let stale = vec![item("c", "id-1.2", "agent-b", "wt-retained")];
    let plan = derive_batch(&stale, &graphs, &facts_of(Vec::new()), &stale_holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.held[0].detail.contains("agent-stale"), "{}", plan.held[0].detail);
    let released = vec![holding("wt-retained", WorktreeBindingState::Retained, "")];
    let plan = derive_batch(&stale, &graphs, &facts_of(Vec::new()), &released, &roomy());
    assert!(plan.admitted(), "an empty holder on Retained means released: {plan:?}");
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::BindAgentRequired);

    // Read-only items do not bind and never trip the sibling check.
    let mut observer = item("c", "id-1.2", "agent-observer", "wt-1");
    observer.read_only = true;
    let ro = vec![item("c", "id-1.1", "agent-a", "wt-1"), observer];
    let plan = derive_batch(&ro, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[1].exclusivity, ExclusivityDecision::ReadOnlyNoBinding);
}

#[test]
fn a_frozen_scope_refuses_every_item_outside_it() {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchTopology, ResolvedMember};
    let graphs = batch_homes();
    let inside = TaskKey::OpenSpec("c".into(), "id-1.1".into());
    let scope = DispatchScope::TaskSet {
        topology: DispatchTopology::ParallelDisjointWorktrees,
        members: vec![ResolvedMember {
            key: inside.clone(),
            title: None,
            claim: None,
            topology: DispatchTopology::ParallelDisjointWorktrees,
        }],
        edges: Vec::new(),
    };
    let batch_scope = BatchScope { scope: &scope, change_members: BTreeSet::new() };
    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        direct_item("adhoc", "agent-d", "wt-d"),
    ];
    let plan = with_lock(|| {
        plan_batch(&items, &[target("c")], &facts_of(Vec::new()), &graphs, &[], Some(&batch_scope), &roomy())
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert!(!by_key.contains_key(&inside));
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&TaskKey::Direct("adhoc".into())].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&TaskKey::Direct("adhoc".into())].leaf, "adhoc");

    let change_scope =
        DispatchScope::Change { change: "c".into(), topology: DispatchTopology::ParallelDisjointWorktrees };
    let wrong_change = TaskKey::OpenSpec("other".into(), "id-1.1".into());
    let direct_key = TaskKey::Direct("adhoc".into());
    let batch_scope = BatchScope {
        scope: &change_scope,
        change_members: BTreeSet::from([inside.clone(), wrong_change.clone(), direct_key.clone()]),
    };
    let mut mixed_graphs = graphs;
    mixed_graphs.insert("other".into(), source(vec![leaf("1.1", &["o.rs"], &[])]));
    let mixed_items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("other", "id-1.1", "agent-o", "wt-o"),
        direct_item("adhoc", "agent-d", "wt-d"),
    ];
    let plan = with_lock(|| {
        plan_batch(
            &mixed_items,
            &[target("c"), target("other")],
            &facts_of(Vec::new()),
            &mixed_graphs,
            &[],
            Some(&batch_scope),
            &roomy(),
        )
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert!(!by_key.contains_key(&inside));
    assert_eq!(by_key[&wrong_change].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&direct_key].reason, HeldReason::ScopeViolation);
}

#[test]
fn a_planner_takes_no_slot_but_its_write_domain_still_arbitrates() {
    let graphs = batch_homes();
    let mut planner = direct_item("plan-docs", "agent-planner", "wt-plan");
    planner.planner = true;
    let workers = vec![planner, item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let window_of_two = Ok(sample(4_096, 0.1, 0.1, 4, Some(0)));
    let plan = derive_batch(&workers, &graphs, &facts_of(Vec::new()), &[], &window_of_two);
    assert_eq!(plan.capacity.as_ref().unwrap().window, 2);
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted.len(), 3);
    let planner_admission =
        plan.admitted.iter().find(|admitted| admitted.admission.key == TaskKey::Direct("plan-docs".into())).unwrap();
    assert_eq!(planner_admission.admission.slot, 0, "a planner occupies no execution slot");
    let slots: Vec<u32> = plan
        .admitted
        .iter()
        .filter(|admitted| admitted.admission.key != TaskKey::Direct("plan-docs".into()))
        .map(|admitted| admitted.admission.slot)
        .collect();
    assert_eq!(slots, vec![0, 1], "only the two workers consume the window of two");

    // A planner whose planning output intersects a worker's write domain is a conflict.
    let mut overlapping = direct_item("plan-docs", "agent-planner", "wt-plan");
    overlapping.planner = true;
    overlapping.claim = Some(frozen(&["a.rs"], &[], "plan-docs"));
    let conflict = vec![overlapping, item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&conflict, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.held.iter().any(|held| held.reason == HeldReason::WriteDomainConflict));
}

#[test]
fn a_planner_key_held_by_an_active_run_does_not_block_the_batch() {
    let graphs = batch_homes();
    let mut holder = run_fact("run-planner", NodeState::Active, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["plan/**"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let mut planner = item("c", "id-1.1", "agent-planner", "wt-plan");
    planner.planner = true;
    let plan = derive_batch(&[planner], &graphs, &facts, &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
}

#[test]
fn startup_sample_and_unaccepted_change_gates_apply_to_the_whole_batch() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];

    let unreconciled = Facts { startup_reconciled: false, ..facts_of(Vec::new()) };
    let plan = derive_batch(&items, &graphs, &unreconciled, &[], &roomy());
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::StartupReconcilePending));

    let plan = derive_batch(
        &items,
        &graphs,
        &facts_of(Vec::new()),
        &[],
        &Err(RpcError::new(KIND_SAMPLE, "no sample", "retry")),
    );
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::SampleUnavailable));

    let unaccepted = BTreeMap::from([(
        "c".to_string(),
        Ok(GraphFacts {
            leaves: graphs["c"].as_ref().unwrap().leaves.clone(),
            accepted: Err(RpcError::new(graph::KIND_UNACCEPTED, "artifacts not accepted", "accept first")),
        }),
    )]);
    let plan = derive_batch(&items, &unaccepted, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::ArtifactsNotAccepted));
}

#[test]
fn mixed_openspec_and_direct_items_admit_together_in_input_order() {
    let graphs = batch_homes();
    let items = vec![direct_item("alpha", "agent-x", "wt-x"), item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[0].admission.key, TaskKey::Direct("alpha".into()));
    assert_eq!(plan.admitted[0].admission.slot, 0);
    assert_eq!(plan.admitted[1].admission.key, TaskKey::OpenSpec("c".into(), "id-1.1".into()));
    assert_eq!(plan.admitted[1].admission.slot, 1);
    assert_eq!(plan.admitted[0].admission.claim, frozen(&["alpha.rs"], &[], "alpha"));
}

fn scoped_facts(scopes: &[(&str, WriteScope)]) -> Facts {
    let mut facts = facts_of(Vec::new());
    facts.agent_scopes = scopes.iter().map(|(agent, scope)| (agent.to_string(), scope.clone())).collect();
    facts
}

#[test]
fn write_scope_holds_out_of_scope_candidates_before_conflict_and_window() {
    let facts = scoped_facts(&[("agent-1", WriteScope::Patterns(vec!["crates/**".into()]))]);
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["docs/readme.md"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
    )]);
    let roomy = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    let result = &roomy.targets[0];
    assert_eq!(result.ready.len(), 1, "{result:?}");
    assert_eq!(result.ready[0].leaf, "id-1.2");
    assert_eq!(result.not_admitted.len(), 1, "{result:?}");
    let held = &result.not_admitted[0];
    assert_eq!(held.leaf, "id-1.1");
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert_eq!(held.reason.name(), "write_scope_out_of_scope");
    assert!(held.detail.contains("docs/readme.md"), "{}", held.detail);
    assert!(held.conflict.is_none(), "an out-of-scope candidate never enters conflict arbitration");

    let tight = derive(&targets, &facts, &graphs, &Ok(sample(1_024, 0.1, 0.1, 4, Some(0))));
    let result = &tight.targets[0];
    let reason_of = |leaf: &str| result.not_admitted.iter().find(|held| held.leaf == leaf).map(|held| held.reason);
    assert_eq!(reason_of("id-1.1"), Some(HeldReason::WriteScopeOutOfScope), "write scope runs before capacity");
    assert_eq!(reason_of("id-1.2"), Some(HeldReason::ResourcePressure));
}

#[test]
fn write_scope_unscoped_tasks_need_whole_repository_and_read_only_agents_do_not_check() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &[], &[])]))]);
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let patterns = scoped_facts(&[("agent-1", WriteScope::Patterns(vec!["crates/**".into()]))]);
    let plan = derive(&targets, &patterns, &graphs, &sampled);
    let held = &plan.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("whole_repository"), "{}", held.detail);
    assert!(plan.targets[0].ready.is_empty());

    let whole = scoped_facts(&[("agent-1", WriteScope::WholeRepository)]);
    let plan = derive(&targets, &whole, &graphs, &sampled);
    assert_eq!(plan.targets[0].ready.len(), 1, "a whole_repository scope claims an unscoped leaf");

    let read_only = scoped_facts(&[("agent-ro", WriteScope::Empty)]);
    let plan = derive(&targets, &read_only, &graphs, &sampled);
    assert_eq!(plan.targets[0].ready.len(), 1, "read-only agents do not take part in the write check");

    let direct = vec![direct_candidate("alpha", &["docs/a.md"], &[], 10)];
    let empty_graphs = BTreeMap::new();
    let plan = derive_direct(&[], &patterns, &empty_graphs, &direct, &sampled);
    let held = &plan.direct_not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("docs/a.md"), "{}", held.detail);
    let unrestricted = derive_direct(&[], &facts_of(Vec::new()), &empty_graphs, &direct, &sampled);
    assert_eq!(unrestricted.direct_ready.len(), 1, "no agent scopes means no scope constraint");
}

#[test]
fn batch_items_out_of_write_scope_are_held_before_conflict_and_window() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["docs/a.md"], &[]), leaf("1.2", &["crates/a/x.rs"], &[])]),
    )]);
    let facts = scoped_facts(&[("agent-a", WriteScope::Patterns(vec!["crates/a/**".into()]))]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-a", "wt-a2")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "an out-of-scope item refuses the whole batch");
    let held = plan.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).expect("held");
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("docs/a.md"), "{}", held.detail);
    assert!(held.conflict.is_none(), "no conflict arbitration for an out-of-scope item");

    let tight = derive_batch(&items, &graphs, &facts, &[], &Ok(sample(1_024, 0.1, 0.1, 4, Some(0))));
    let held = tight.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).unwrap();
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope, "write scope runs before capacity");

    let separate = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let uncovered = derive_batch(&separate, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(uncovered.admitted(), "no agent scopes means no scope constraint: {uncovered:?}");
}

#[test]
fn agent_scopes_gather_effective_snapshots_of_non_terminal_runs_and_skip_read_only() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier,
    };

    let grant = |id: &str, agent: &str, rules: Vec<PermissionRule>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: None,
        issuer: crate::orchestration::authority::Principal::Human("owner".into()),
        grantee: crate::orchestration::authority::Principal::Agent(agent.into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules,
        expires_at_ms: None,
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
    let mut authority = AuthorityStore::new();
    authority
        .insert_root_grant(grant(
            "g-writer",
            "run-planner",
            vec![PermissionRule::new("code:write", "crates/**", PermissionTier::Allow)],
        ))
        .unwrap();
    authority
        .insert_root_grant(grant(
            "g-reader",
            "run-reader",
            vec![PermissionRule::new("repo:read", "*", PermissionTier::Allow)],
        ))
        .unwrap();
    authority
        .insert_root_grant(grant(
            "g-finished",
            "run-finished",
            vec![PermissionRule::new("code:write", "crates/**", PermissionTier::Allow)],
        ))
        .unwrap();
    let runs = vec![
        run_fact("run-planner", NodeState::Active, "c", "id-1.1"),
        run_fact("run-reader", NodeState::Active, "c", "id-1.2"),
        run_fact("run-finished", NodeState::Completed, "c", "id-1.3"),
    ];
    let scopes = gather_agent_scopes(&authority, &runs, 1_000);
    assert_eq!(scopes.len(), 1, "{scopes:?}");
    assert_eq!(scopes["run-planner"], WriteScope::Patterns(vec!["crates/**".into()]));
    assert!(!scopes.contains_key("run-reader"), "a read-only agent stays out of write checks");
    assert!(!scopes.contains_key("run-finished"), "terminal runs carry no live write scope");
}

fn idle_agent_fact(agent: &str, worktree: &str, holder: Option<&str>, write_scope: WriteScope) -> IdleAgentFact {
    IdleAgentFact {
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        holder_agent_uuid: holder.map(str::to_string),
        write_scope,
    }
}

fn reuse_facts(runs: Vec<RunFact>, idle_agents: Vec<IdleAgentFact>, reuse_idle_agent_by_write_scope: bool) -> Facts {
    Facts { reuse_idle_agent_by_write_scope, idle_agents, ..facts_of(runs) }
}

#[test]
fn idle_agent_reuse_switch_off_keeps_new_agent_path_and_on_records_reused_agent() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["crates/a.rs"], &[])]))]);
    let idle = vec![idle_agent_fact(
        "agent-idle",
        "wt-idle",
        Some("agent-idle"),
        WriteScope::Patterns(vec!["crates/**".into()]),
    )];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let off = derive(&targets, &reuse_facts(Vec::new(), idle.clone(), false), &graphs, &sampled);
    assert_eq!(off.admitted(), 1);
    let admission = &off.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None, "switch off keeps the new-agent path");
    assert_eq!(admission.reuse_refused, None, "switch off records no refusal");
    let json = serde_json::to_value(admission).expect("serializes");
    assert!(json.get("reused_agent_uuid").is_none(), "{json}");
    assert!(json.get("reuse_refused").is_none(), "{json}");

    let on = derive(&targets, &reuse_facts(Vec::new(), idle.clone(), true), &graphs, &sampled);
    assert_eq!(on.admitted(), 1);
    let admission = &on.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(admission.reuse_refused, None);

    let direct = vec![direct_candidate("alpha", &["crates/a.rs"], &[], 1_000)];
    let on_direct = derive_direct(&[], &reuse_facts(Vec::new(), idle, true), &BTreeMap::new(), &direct, &sampled);
    assert_eq!(on_direct.direct_ready.len(), 1);
    assert_eq!(on_direct.direct_ready[0].reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(on_direct.direct_ready[0].reuse_refused, None);
}

#[test]
fn idle_agent_reuse_refusals_fall_back_to_a_new_agent_with_the_reason() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["docs/a.md"], &[])]))]);
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let narrow = reuse_facts(
        Vec::new(),
        vec![idle_agent_fact(
            "agent-idle",
            "wt-idle",
            Some("agent-idle"),
            WriteScope::Patterns(vec!["crates/**".into()]),
        )],
        true,
    );
    let plan = derive(&targets, &narrow, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("write_scope_out_of_scope"));

    let shared = reuse_facts(
        Vec::new(),
        vec![idle_agent_fact("agent-idle", "wt-idle", Some("other-agent"), WriteScope::WholeRepository)],
        true,
    );
    let plan = derive(&targets, &shared, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("not_sole_holder"));

    let none = reuse_facts(Vec::new(), Vec::new(), true);
    let plan = derive(&targets, &none, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("no_idle_agent"));

    let mut holder = run_fact("run-holder", NodeState::Active, "c", "id-other");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["crates/other.rs"], &[], "other");
    let conflict = reuse_facts(
        vec![holder],
        vec![idle_agent_fact(
            "agent-idle",
            "wt-idle",
            Some("agent-idle"),
            WriteScope::Patterns(vec!["crates/**".into(), "docs/**".into()]),
        )],
        true,
    );
    let plan = derive(&targets, &conflict, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("write_domain_conflict"));
}

#[test]
fn idle_agent_reuse_also_marks_batch_admissions() {
    let graphs = batch_homes();
    let idle = vec![idle_agent_fact("agent-idle", "wt-idle", Some("agent-idle"), WriteScope::WholeRepository)];
    let items = vec![item("c", "id-1.1", "agent-new", "wt-new")];
    let off = derive_batch(&items, &graphs, &reuse_facts(Vec::new(), idle.clone(), false), &[], &roomy());
    assert!(off.admitted(), "{off:?}");
    assert_eq!(off.admitted[0].admission.reused_agent_uuid, None);
    assert_eq!(off.admitted[0].admission.reuse_refused, None);

    let on = derive_batch(&items, &graphs, &reuse_facts(Vec::new(), idle, true), &[], &roomy());
    assert!(on.admitted(), "{on:?}");
    assert_eq!(on.admitted[0].admission.reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(on.admitted[0].admission.reuse_refused, None);
}
