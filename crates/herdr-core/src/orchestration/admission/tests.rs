use super::*;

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

fn run_fact(id: &str, state: State, change: &str, leaf: &str) -> RunFact {
    RunFact {
        run_id: id.into(),
        attempt: 1,
        state,
        change: change.into(),
        leaf: leaf.into(),
        key: TaskKey::OpenSpec(change.into(), leaf.into()),
        repo_id: None,
        claim: None,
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
    Sample {
        host: None,
        load1,
        load5,
        cpus,
        available_bytes: available_mb << 20,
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
    assert!(!plenty.load_limited);
    let tight = capacity(&sample(2_512, 0.5, 0.5, 8, Some(0)), 0);
    assert_eq!(tight.window, 0, "below the floor plus one reserve is no room");
    let recorded = capacity(&sample(8_192, 0.5, 0.5, 8, Some(1)), 3);
    assert_eq!(recorded.slots_in_use, 3, "the larger of the recorded and the sampled occupancy");
}

#[test]
fn load_bands_gate_the_window() {
    for (load, windows) in [
        (3.999_999, [0, 1, 2, 6]),
        (4.0, [0, 1, 1, 3]),
        (6.999_999, [0, 1, 1, 3]),
        (7.0, [0, 1, 1, 1]),
        (9.999_999, [0, 1, 1, 1]),
        (10.0, [0, 0, 0, 0]),
    ] {
        for (available_mb, expected) in
            [(2_048, windows[0]), (3_072, windows[1]), (4_096, windows[2]), (8_192, windows[3])]
        {
            let capacity = capacity(&sample(available_mb, load, load, 4, Some(0)), 0);
            assert_eq!(capacity.window, expected, "load {load} on 4 CPUs with {available_mb} MiB available");
            assert_eq!(capacity.load_limited, load == 10.0, "load {load} on 4 CPUs");
        }
    }
}

#[test]
fn load_bands_gate_the_plan() {
    let (targets, graphs, _) = homes();
    let ceiling = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(8_192, 10.0, 10.0, 4, Some(0))));
    assert_eq!(ceiling.admitted(), 0);
    let held = &ceiling.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::ResourcePressure);
    assert_eq!(held.detail, "the effective load is at the ceiling on 4 CPUs");
    let derated = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(4_096, 4.0, 4.0, 4, Some(0))));
    assert_eq!(derated.admitted(), 1, "a memory window of two halved rounding up admits one");
    assert_eq!(derated.targets[0].not_admitted[0].reason, HeldReason::WindowFull);
}

#[test]
fn recorded_occupancy_defers_to_the_sample() {
    let recorded = capacity(&sample(8_192, 0.1, 0.1, 8, Some(2)), 1);
    assert_eq!(recorded.slots_in_use, 2, "a live terminal the records missed still occupies a slot");
    let fewer = capacity(&sample(8_192, 0.1, 0.1, 8, Some(0)), 2);
    assert_eq!(fewer.slots_in_use, 2, "a record the sample cannot see still occupies a slot");
}

#[test]
fn a_shrinking_window_never_revokes_a_reservation() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &[]), leaf("1.2", &["b.rs"], &[]), leaf("1.9", &["z.rs"], &[])]),
    )]);
    let mut holder = run_fact("0123456789abcdef01234567", State::Admitted, "c", "id-1.9");
    holder.claim = Some(frozen(&["z.rs"], &[], "1.9"));
    let facts = facts_of(vec![holder]);
    let shrunk = derive(&targets, &facts, &graphs, &Ok(sample(2_512, 0.1, 0.1, 4, Some(0))));
    assert_eq!(shrunk.admitted(), 0, "a window of zero admits nothing");
    assert_eq!(shrunk.runs.len(), 1, "and revokes nothing: the admitted run is still recorded in the plan");
    assert_eq!(shrunk.runs[0].state, State::Admitted);
    let held = &shrunk.targets[0].not_admitted;
    assert_eq!(held[0].reason, HeldReason::ResourcePressure);
    let grown = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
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
    let plan = derive(&targets, &facts_of(Vec::new()), &graphs, &Ok(sample(3_072, 0.1, 0.1, 4, Some(0))));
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
    let mut running = run_fact("0123456789abcdef01234567", State::Executing, "c", "id-1.1");
    running.terminal = Some("t1".into());
    running.claim = Some(frozen(&["crates/x/**"], &[], "1.1"));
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
    for state in [State::Settled, State::Verified, State::Reaped] {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["frontend/src/a.ts"], &[]), leaf("1.2", &["frontend/src/b.ts"], &[])]),
        )]);
        let mut finished = run_fact("finished1", state, "c", "id-1.1");
        finished.repo_id = Some("repo1".into());
        finished.claim = Some(frozen(&["frontend/src/**"], &[], "1.1"));
        let plan = derive(&targets, &facts_of(vec![finished]), &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
        assert_eq!(plan.admitted(), 2, "{state:?}: both leaves admit");
        assert_eq!(
            plan.targets[0].ready.iter().map(|admission| admission.leaf.as_str()).collect::<Vec<_>>(),
            vec!["id-1.1", "id-1.2"],
            "{state:?}: the finished run neither holds its own key nor conflicts with an overlapping leaf"
        );
        assert!(plan.targets[0].not_admitted.is_empty(), "{state:?}: {:?}", plan.targets[0].not_admitted);

        let mut legacy = run_fact("finished2", state, "c", "id-9.9");
        legacy.repo_id = Some("repo1".into());
        let single = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["frontend/src/a.ts"], &[])]))]);
        let plan = derive(&targets, &facts_of(vec![legacy]), &single, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
        assert_eq!(
            plan.admitted(),
            1,
            "{state:?}: a finished record without a claim no longer holds the whole repository"
        );
        assert!(plan.targets[0].not_admitted.is_empty(), "{state:?}: {:?}", plan.targets[0].not_admitted);
    }
}

#[test]
fn live_and_parked_runs_still_hold_their_key_and_write_domain() {
    for state in [State::Executing, State::Blocked, State::NeedsHuman] {
        let targets = vec![target("c")];
        let graphs = BTreeMap::from([(
            "c".to_string(),
            source(vec![leaf("1.1", &["frontend/src/a.ts"], &[]), leaf("1.2", &["other/b.rs"], &[])]),
        )]);
        let mut holder = run_fact("holder1", state, "c", "id-1.1");
        holder.repo_id = Some("repo1".into());
        holder.claim = Some(frozen(&["other/b.rs"], &[], "1.1"));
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
    let mut holder = run_fact("0123456789abcdef01234567", State::Executing, "c", "id-1.9");
    holder.claim = Some(frozen(&["z.rs"], &[], "1.9"));
    let busy = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![holder])
    };
    let first = derive(&targets, &busy, &graphs, &window_two);
    assert_eq!(first.admitted(), 1, "a window of two has one slot beside the running worker");
    assert_eq!(first.targets[0].ready[0].leaf, "id-1.1", "and the slot goes to the next leaf");
    let freed = Facts { repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]), ..facts_of(Vec::new()) };
    let second = derive(&targets, &freed, &graphs, &Ok(sample(4_096, 0.1, 0.1, 4, Some(0))));
    assert_eq!(second.admitted(), 2, "both slots refill on the next pass, with no wait for any round");
    assert_eq!(
        second.targets[0].ready.iter().map(|a| a.leaf.as_str()).collect::<Vec<_>>(),
        vec!["id-1.1", "id-1.2"],
        "the freed holder's own leaf is eligible again and waits behind the two refills"
    );
}

#[test]
fn reclaim_and_person_sets_are_read_from_the_records() {
    let facts = facts_of(vec![
        run_fact("a", State::Verified, "c", "id-1.1"),
        run_fact("b", State::NeedsHuman, "c", "id-1.2"),
        run_fact("c", State::Executing, "c", "id-1.3"),
        run_fact("d", State::Reaped, "c", "id-1.4"),
        run_fact("e", State::Settled, "c", "id-1.5"),
    ]);
    let plan = derive(
        &[target("c")],
        &facts,
        &BTreeMap::from([("c".to_string(), source(vec![]))]),
        &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))),
    );
    assert_eq!(
        plan.reclaim.iter().map(|reap| reap.run_id.as_str()).collect::<Vec<_>>(),
        vec!["a", "d", "e"],
        "settled, verified, and reaped records stay listed for reclaim even though they hold no claim"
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
        vec![("a".to_string(), "id-1.2".to_string()), ("b".to_string(), "id-1.1".to_string())],
        "the leaf seen ready longest goes first"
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
        vec![("a".to_string(), "id-1.1".to_string()), ("a".to_string(), "id-1.2".to_string())],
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
    let read_target = graph::Target { checkout: &root, change: "c" };
    let source = graph::read(&read_target, &runner)
        .map(|leaves| graph::GraphFacts { leaves, accepted: graph::accepted(&read_target, &runner) });
    let graphs = BTreeMap::from([("c".to_string(), source)]);
    let plan = {
        let st = core.lock();
        let now_ms = 1_000;
        let facts = Facts::gather(&st, core.startup_reconciled(), now_ms, BTreeMap::new());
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
        attempt: 1,
        state: State::Executing,
        parked_from: None,
        park_reason: None,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        panel: crate::orchestration::run::Panel::NoPanel,
        role: "worker".into(),
        work_role: Some("worker".into()),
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
        lease_id: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        report: Default::default(),
        last_exit: Default::default(),
        rounds: Vec::new(),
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
fn mixed_sources_obey_one_cap_and_source_order_at_the_same_instant() {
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
    assert_eq!(
        admitted_keys(&plan),
        vec![(TaskKey::OpenSpec("c".into(), "id-1.1".into()), 0), (TaskKey::OpenSpec("c".into(), "id-1.2".into()), 1),],
        "at the same instant graph leaves go first, by leaf id, and the shared cap admits two"
    );
    let held_keys: Vec<TaskKey> = plan
        .targets
        .iter()
        .flat_map(|target| target.not_admitted.iter().map(|held| held.key.clone()))
        .chain(plan.direct_not_admitted.iter().map(|held| held.key.clone()))
        .collect();
    assert_eq!(held_keys.len(), 4, "one graph leaf and three direct tasks are held: {held_keys:?}");
    assert!(
        plan.direct_not_admitted.iter().all(|held| held.reason == HeldReason::Capped),
        "over-cap direct tasks report capped while the window has room"
    );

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
    let mut direct_holder = run_fact("directrun1", State::Executing, "", "check-x");
    direct_holder.key = TaskKey::Direct("check-x".into());
    direct_holder.repo_id = Some("repo1".into());
    direct_holder.claim = Some(frozen(&["crates/x/**"], &["worktree/docs"], "check-x"));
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
    let mut graph_holder = run_fact("graphrun1", State::Executing, "c", "id-1.1");
    graph_holder.repo_id = Some("repo1".into());
    graph_holder.claim = Some(frozen(&["crates/x/**"], &[], "1.1"));
    let facts = facts_of(vec![graph_holder]);
    let direct = vec![direct_candidate("check-x", &["crates/x/a.rs"], &[], 1_000)];
    let plan = derive_direct(&targets, &facts, &graphs, &direct, &sample_ok);
    assert_eq!(plan.direct_not_admitted.len(), 1);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::WriteDomainConflict);
    assert!(plan.direct_not_admitted[0].detail.contains("graphrun1"), "{}", plan.direct_not_admitted[0].detail);

    // The same holder in another repository blocks nobody.
    let mut foreign = run_fact("directrun2", State::Executing, "", "check-x");
    foreign.key = TaskKey::Direct("check-x".into());
    foreign.repo_id = Some("repo2".into());
    foreign.claim = Some(frozen(&["crates/x/**"], &[], "check-x"));
    let plan = derive_direct(&targets, &facts_of(vec![foreign]), &graphs, &direct, &sample_ok);
    assert_eq!(plan.admitted(), 2, "cross-repository claims never meet: {plan:?}");
}

#[test]
fn a_legacy_holder_without_a_claim_holds_the_whole_repository() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["a.rs"], &[])]))]);
    let legacy = run_fact("legacyrun1", State::Executing, "c", "id-9.9");
    let facts = Facts {
        live: BTreeMap::from([("t1".to_string(), true)]),
        repos: BTreeMap::from([("w1".to_string(), "repo1".to_string())]),
        ..facts_of(vec![legacy])
    };
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    assert_eq!(plan.admitted(), 0, "a missing claim conservatively holds the whole repository");
    assert_eq!(plan.targets[0].not_admitted[0].reason, HeldReason::WriteDomainConflict);
}

#[test]
fn a_holder_keeps_its_frozen_claim_after_its_document_changes() {
    let targets = vec![target("c")];
    // The holder was admitted for crates/x/**; the document now says crates/y/**.
    let mut holder = run_fact("graphrun1", State::Executing, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = Some(frozen(&["crates/x/**"], &[], "1.1"));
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
