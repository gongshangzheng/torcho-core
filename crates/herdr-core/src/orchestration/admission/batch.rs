use super::*;

/// One explicitly selected member of a batch. The key addresses a graph
/// leaf (OpenSpec) or a direct task; the Agent and Worktree are the execution
/// identity the item wants to bind. Direct items carry their frozen claim.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchItem {
    pub key: TaskKey,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub read_only: bool,
    /// A Planner's coordination identity: it takes no execution slot and no
    /// task-key arbitration, but its planning output's write domain still
    /// arbitrates against every sibling and active run.
    pub planner: bool,
    pub claim: Option<ClaimSnapshot>,
}

/// An active Agent's recorded hold on a Worktree, copied under the state lock
/// for the one-to-one check. The batch never reads the store itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorktreeHolding {
    pub worktree_uuid: String,
    pub generation: u64,
    pub state: WorktreeBindingState,
    pub holder_agent_uuid: String,
}

/// One selected item the batch would reserve. Read-only output; the batch
/// creates no record until every item passes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct BatchAdmission {
    pub admission: Admission,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub exclusivity: ExclusivityDecision,
}

/// What a batch pass decided. All-or-nothing: `held` is empty exactly when
/// every item is in `admitted`; any hold leaves `admitted` empty so nothing
/// is reserved and the same request can retry once conditions change.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct BatchPlan {
    pub evaluated_ms: u64,
    pub capacity: Option<Capacity>,
    pub admitted: Vec<BatchAdmission>,
    pub held: Vec<Held>,
}

impl BatchPlan {
    pub fn admitted(&self) -> bool {
        self.held.is_empty()
    }
}

/// A frozen `item 128` scope a batch is checked against, and the change
/// names it admits for a `Change` scope.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchScope<'a> {
    pub scope: &'a DispatchScope,
    pub change_members: BTreeSet<TaskKey>,
}

fn batch_held(
    key: &TaskKey,
    leaf: &str,
    position: &str,
    reason: HeldReason,
    detail: String,
    conflict: Option<Conflict>,
) -> Held {
    Held { key: key.clone(), leaf: leaf.to_string(), position: position.to_string(), reason, detail, conflict }
}

fn batch_scope_violation(
    item: &BatchItem,
    actual_claim: Option<&ClaimSnapshot>,
    scope: Option<&BatchScope<'_>>,
) -> Option<String> {
    let scope = scope?;
    let matched_claim = match scope.scope {
        DispatchScope::Task(member) if member.key == item.key => member.claim.as_ref(),
        DispatchScope::TaskSet { members, .. } => match members.iter().find(|member| member.key == item.key) {
            Some(member) => member.claim.as_ref(),
            None => return Some(format!("task {:?} is outside the frozen dispatch scope", item.key)),
        },
        DispatchScope::Change { change, .. }
            if matches!(&item.key, TaskKey::OpenSpec(item_change, _) if item_change == change)
                && scope.change_members.contains(&item.key) =>
        {
            None
        }
        _ => return Some(format!("task {:?} is outside the frozen dispatch scope", item.key)),
    };
    let Some(frozen) = matched_claim else {
        return None;
    };
    let Some(actual) = actual_claim else {
        return Some(format!("task {:?} carries no claim to check against frozen dispatch scope", item.key));
    };
    match frozen.scope {
        ClaimScope::WholeRepository => None,
        ClaimScope::Proven => write_scope_covers(&WriteScope::Patterns(frozen.files.clone()), actual)
            .err()
            .map(|violation| format!("task {:?} exceeds frozen dispatch scope: {violation}", item.key)),
        ClaimScope::Unscoped if actual.scope == ClaimScope::Unscoped => None,
        ClaimScope::Unscoped => Some(format!("task {:?} exceeds frozen unscoped dispatch scope", item.key)),
    }
}

/// Decide one batch of explicitly selected items. Runs under the core state
/// lock, performs no IO, and writes nothing. Unselected startable leaves of
/// the graph never become candidates and so take no slot. Every item is
/// evaluated and every failure is reported with its own reason, so a caller
/// sees each item's cause; a single failure empties `admitted`.
pub fn plan_batch(
    items: &[BatchItem],
    targets: &[Target],
    facts: &Facts,
    graphs: &Graphs,
    holdings: &[WorktreeHolding],
    scope: Option<&BatchScope<'_>>,
    sample: &Result<Sample, RpcError>,
) -> BatchPlan {
    debug_assert!(crate::runtime::holding_state_lock(), "the batch admission plan runs under the core state lock");
    let mut plan = BatchPlan {
        evaluated_ms: facts.now_ms,
        capacity: sample.as_ref().ok().map(|sample| capacity(sample, facts.recorded_slots())),
        admitted: Vec::new(),
        held: Vec::new(),
    };

    // Resolve every selected item to a candidate against the full graph, so
    // dependency context is preserved and a missing leaf is a named refusal.
    let mut candidates: Vec<Candidate> = Vec::with_capacity(items.len());
    let mut candidate_positions: Vec<String> = Vec::with_capacity(items.len());
    for item in items {
        let (leaf, position, repo_id, change) = match &item.key {
            TaskKey::OpenSpec(change, leaf_id) => {
                let Some(target) = targets.iter().find(|target| target.change == *change) else {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::DependencyNotReady,
                        format!("change {change} has no graph target in this batch"),
                        None,
                    ));
                    continue;
                };
                let graph = match graphs.get(change) {
                    Some(Ok(graph)) => graph,
                    Some(Err(error)) => {
                        plan.held.push(batch_held(
                            &item.key,
                            leaf_id,
                            leaf_id,
                            HeldReason::DependencyNotReady,
                            error.message.clone(),
                            None,
                        ));
                        continue;
                    }
                    None => {
                        plan.held.push(batch_held(
                            &item.key,
                            leaf_id,
                            leaf_id,
                            HeldReason::DependencyNotReady,
                            format!("no graph was read for change {change}"),
                            None,
                        ));
                        continue;
                    }
                };
                if let Err(error) = &graph.accepted {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::ArtifactsNotAccepted,
                        error.message.clone(),
                        None,
                    ));
                    continue;
                }
                let Some(leaf) = graph.leaves.iter().find(|leaf| leaf.id == *leaf_id) else {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::DependencyNotReady,
                        format!("leaf {leaf_id} is not in the graph of change {change}"),
                        None,
                    ));
                    continue;
                };
                if !graph::startable(leaf) {
                    let blockers = leaf
                        .entry
                        .blocked_by
                        .iter()
                        .map(|blocker| blocker.dependency.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let detail = if leaf.delivery.closed {
                        format!("leaf {leaf_id} is closed")
                    } else if blockers.is_empty() {
                        format!("leaf {leaf_id} is not ready")
                    } else {
                        format!("leaf {leaf_id} is blocked by {blockers}")
                    };
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        &leaf.position,
                        HeldReason::DependencyNotReady,
                        detail,
                        None,
                    ));
                    continue;
                }
                (Some(leaf.clone()), leaf.position.clone(), target.repo_id.clone(), change.clone())
            }
            TaskKey::Direct(task_id) => {
                let repo_id = targets.first().map(|target| target.repo_id.clone()).unwrap_or_default();
                (None, task_id.clone(), repo_id, String::new())
            }
        };
        let leaf_id = leaf.as_ref().map(|leaf| leaf.id.clone()).unwrap_or_else(|| position.clone());
        let leaf_claim = leaf.as_ref().map(Claim::of);
        let leaf_snapshot = leaf_claim.as_ref().map(ClaimSnapshot::from_graph);
        let actual_claim = leaf_snapshot.as_ref().or(item.claim.as_ref());
        if let Some(detail) = batch_scope_violation(item, actual_claim, scope) {
            plan.held.push(batch_held(&item.key, &leaf_id, &position, HeldReason::ScopeViolation, detail, None));
            continue;
        }
        // A task selected twice would hand one leaf to two Agents; the second
        // selection is reported against the sibling that holds the key.
        if candidates.iter().any(|seen| seen.key == item.key) {
            plan.held.push(batch_held(
                &item.key,
                &leaf_id,
                &position,
                HeldReason::TaskKeyHeld,
                format!("task {:?} is selected twice in this batch", item.key),
                None,
            ));
            continue;
        }
        if !item.planner {
            let held_by = facts.runs.iter().find(|run| {
                holds_claim(run.state)
                    && if run.claims.is_empty() {
                        run.key == item.key
                    } else {
                        run.claims.iter().any(|claimed| claimed.key == item.key)
                    }
            });
            if let Some(run) = held_by {
                let detail = format!(
                    "task {:?} is held by run {} attempt {} ({})",
                    item.key,
                    run.run_id,
                    run.attempt,
                    run.state.name()
                );
                plan.held.push(batch_held(&item.key, &leaf_id, &position, HeldReason::TaskKeyHeld, detail, None));
                continue;
            }
        }
        let (claim, snapshot) = match (leaf_claim, leaf_snapshot) {
            (Some(claim), Some(snapshot)) => (claim, snapshot),
            _ => {
                let Some(snapshot) = &item.claim else {
                    plan.held.push(batch_held(
                        &item.key,
                        &leaf_id,
                        &position,
                        HeldReason::DependencyNotReady,
                        "direct task carries no frozen claim".into(),
                        None,
                    ));
                    continue;
                };
                (snapshot.to_graph_claim(&position), snapshot.clone())
            }
        };
        let since = facts.ready_since.get(&item.key).copied().unwrap_or(facts.now_ms);
        candidates.push(Candidate {
            key: item.key.clone(),
            repo_id,
            change,
            leaf: leaf.as_ref().map(|leaf| leaf.id.clone()).unwrap_or_else(|| position.clone()),
            claim,
            snapshot,
            since,
            target: None,
            position: position.clone(),
            workspace_name: leaf
                .as_ref()
                .and_then(|leaf| graph::checkout(leaf).ok().flatten())
                .unwrap_or_else(|| position.clone()),
            role: leaf.as_ref().and_then(|leaf| leaf.task_role.clone()).unwrap_or_else(|| "executor".to_string()),
            driver: leaf.as_ref().and_then(|leaf| leaf.driver.clone()),
        });
        candidate_positions.push(position);
    }
    if !plan.held.is_empty() {
        return plan;
    }

    if !facts.startup_reconciled {
        let detail = facts.startup_error.as_deref().map(|error| format!(": {error}")).unwrap_or_default();
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::StartupReconcilePending,
                format!("the startup reconcile of run records has not run{detail}"),
                None,
            ));
        }
        return plan;
    }
    let Some(capacity) = plan.capacity.clone() else {
        let detail = sample
            .as_ref()
            .err()
            .map(|error| error.message.clone())
            .unwrap_or_else(|| "the sample could not be taken".to_string());
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::SampleUnavailable,
                detail.clone(),
                None,
            ));
        }
        return plan;
    };

    // Phase one: per-item arbitration against active runs, batch siblings, and
    // the Worktree one-to-one rule. Every item is checked so each gets a cause.
    // `candidates` is index-aligned with `items`: the early return above
    // guarantees every item resolved to exactly one candidate.
    let executing: Vec<usize> =
        items.iter().enumerate().filter(|(_, item)| !item.planner).map(|(index, _)| index).collect();
    let mut sibling_claims: Vec<Candidate> = Vec::new();
    let mut sibling_worktrees: BTreeMap<&str, &str> = BTreeMap::new();
    let mut agents_worktrees: BTreeMap<&str, &str> = BTreeMap::new();
    for (index, candidate) in candidates.iter().enumerate() {
        let item = &items[index];
        let position = &candidate_positions[index];
        if let Some(detail) = write_scope_hold(facts, Some(item.agent_uuid.as_str()), &candidate.snapshot) {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                position,
                HeldReason::WriteScopeOutOfScope,
                detail,
                None,
            ));
            continue;
        }
        if let Some(conflict) = first_conflict(candidate, facts, &sibling_claims) {
            let reason = match conflict.crash {
                graph::Crash::Resource { .. } => HeldReason::ResourceConflict,
                _ => HeldReason::WriteDomainConflict,
            };
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                position,
                reason,
                conflict.detail(),
                Some(conflict),
            ));
        }
        if !item.read_only {
            match sibling_worktrees.get(item.worktree_uuid.as_str()) {
                Some(holder_agent) => {
                    let detail = if *holder_agent == item.agent_uuid {
                        format!(
                            "two batch items bind worktree {} to the same agent {}; parallel batch items require distinct worktrees",
                            item.worktree_uuid, item.agent_uuid
                        )
                    } else {
                        format!(
                            "two batch items bind worktree {} to agents {holder_agent} and {}",
                            item.worktree_uuid, item.agent_uuid
                        )
                    };
                    plan.held.push(batch_held(
                        &candidate.key,
                        &candidate.leaf,
                        position,
                        HeldReason::WorktreeExclusivity,
                        detail,
                        None,
                    ));
                }
                None => {
                    sibling_worktrees.insert(item.worktree_uuid.as_str(), item.agent_uuid.as_str());
                }
            }
            if let Some(previous) = agents_worktrees.insert(item.agent_uuid.as_str(), item.worktree_uuid.as_str()) {
                if previous != item.worktree_uuid {
                    plan.held.push(batch_held(
                        &candidate.key,
                        &candidate.leaf,
                        position,
                        HeldReason::WorktreeExclusivity,
                        format!(
                            "agent {} is bound to two worktrees in this batch: {previous} and {}",
                            item.agent_uuid, item.worktree_uuid
                        ),
                        None,
                    ));
                }
            }
            if let Some(other) = holdings.iter().find(|holding| {
                !holding.holder_agent_uuid.is_empty()
                    && holding.holder_agent_uuid == item.agent_uuid
                    && holding.worktree_uuid != item.worktree_uuid
            }) {
                plan.held.push(batch_held(
                    &candidate.key,
                    &candidate.leaf,
                    position,
                    HeldReason::WorktreeExclusivity,
                    format!(
                        "agent {} already holds worktree {} ({:?}); cannot bind {}",
                        item.agent_uuid, other.worktree_uuid, other.state, item.worktree_uuid
                    ),
                    None,
                ));
            }
        }
        // A holding names a released Worktree when its holder is blank; that
        // is the retained-after-exit shape BindAgent binds.
        let holding = holdings.iter().find(|holding| holding.worktree_uuid == item.worktree_uuid);
        let exclusivity = check_worktree_exclusivity(&WorktreeExclusivityInput {
            worktree_uuid: &item.worktree_uuid,
            generation: holding.map(|holding| holding.generation).unwrap_or(0),
            state: holding.map(|holding| holding.state).unwrap_or(WorktreeBindingState::Ready),
            current_holder_agent_uuid: holding.and_then(|holding| {
                (!holding.holder_agent_uuid.is_empty()).then_some(holding.holder_agent_uuid.as_str())
            }),
            candidate_agent_uuid: &item.agent_uuid,
            shared_write_domain: candidate.snapshot.scope == ClaimScope::WholeRepository,
            read_only: item.read_only,
        });
        match exclusivity {
            Ok(exclusivity) if plan.held.iter().all(|held| held.key != candidate.key) => {
                let (reused_agent_uuid, reuse_refused) =
                    idle_reuse_fields(facts, &candidate.repo_id, &candidate.snapshot);
                plan.admitted.push(BatchAdmission {
                    admission: Admission {
                        key: candidate.key.clone(),
                        repo_id: candidate.repo_id.clone(),
                        change: candidate.change.clone(),
                        leaf: candidate.leaf.clone(),
                        position: candidate.position.clone(),
                        workspace_name: candidate.workspace_name.clone(),
                        role: candidate.role.clone(),
                        driver: candidate.driver.clone(),
                        patterns: candidate.snapshot.files.clone(),
                        resources: candidate.snapshot.resources.clone(),
                        claim: candidate.snapshot.clone(),
                        slot: 0,
                        reused_agent_uuid,
                        reuse_refused,
                    },
                    agent_uuid: item.agent_uuid.clone(),
                    worktree_uuid: item.worktree_uuid.clone(),
                    exclusivity,
                });
            }
            Ok(_) => {}
            Err(error) => {
                plan.held.push(batch_held(
                    &candidate.key,
                    &candidate.leaf,
                    position,
                    HeldReason::WorktreeExclusivity,
                    error.message,
                    None,
                ));
            }
        }
        sibling_claims.push(candidate.clone());
    }
    if !plan.held.is_empty() {
        plan.admitted.clear();
        return plan;
    }

    // Phase two: the whole batch must fit at once. No subset starts and no
    // item queues; the window is the shared one with no bypass.
    let executing_count = executing.len() as u32;
    if capacity.window == 0 {
        let memory_room = capacity.available_bytes.saturating_sub(SAFETY_FLOOR_BYTES) / WORKER_RESERVE_BYTES;
        let detail = if memory_room == 0 {
            format!(
                "less than the {} MiB floor plus one {} MiB worker reserve is available",
                SAFETY_FLOOR_BYTES >> 20,
                WORKER_RESERVE_BYTES >> 20
            )
        } else {
            format!(
                "less than the {CPU_SAFETY_FLOOR_PERCENT} percent CPU floor plus one {WORKER_CPU_MILLICORES} millicore worker budget is free on {} CPUs",
                capacity.cpus
            )
        };
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::ResourcePressure,
                detail.clone(),
                None,
            ));
        }
        plan.admitted.clear();
        return plan;
    }
    if executing_count > capacity.window {
        let detail =
            format!("the batch needs {executing_count} slots but the window holds {} for this host", capacity.window);
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::WindowFull,
                detail.clone(),
                None,
            ));
        }
        plan.admitted.clear();
        return plan;
    }
    let mut slot = 0u32;
    for (index, admission) in plan.admitted.iter_mut().enumerate() {
        if executing.contains(&index) {
            admission.admission.slot = slot;
            slot += 1;
        }
    }
    plan
}
