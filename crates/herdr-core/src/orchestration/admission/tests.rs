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
    let common = crate::orchestration::git::common_dir(&root).await;
    {
        let mut st = core.lock();
        if let Ok(common) = common {
            let _ = st.orchestration.workspaces.register_repository_with_common_dir(&common, 1_000);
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
