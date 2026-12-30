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
    for state in [NodeState::Completed, NodeState::Failed, NodeState::Cancelled] {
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
fn verifying_runs_hold_the_key_and_write_domain_until_completion() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.7", &["crates/x/a.rs"], &[])]),
    )]);
    let mut verifying = run_fact("0123456789abcdef01234567", NodeState::Verifying, "c", "id-1.1");
    verifying.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![verifying])
    };
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    assert_eq!(plan.admitted(), 0, "a verifying run still holds its key and write domain");
    let held = &plan.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteDomainConflict);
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
        "verifying records stay listed for automatic completion"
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
        st.orchestration.sync_workspaces_to_core();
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

#[path = "tests_direct.rs"]
mod tests_direct;
#[path = "tests_batch.rs"]
mod tests_batch;
use tests_direct::{admitted_keys, sample_run};
