use super::*;

impl CoreStore {
    pub fn tx_admission(&mut self, req: AdmissionTx) -> Result<AdmissionReceipt, RpcError> {
        self.validate_decision_cursors()?;
        let worktree = req
            .worktree_uuid
            .as_deref()
            .or_else(|| self.state.agents.get(&req.agent_uuid).and_then(|a| a.worktree_uuid.as_deref()));
        self.check_handoff_barrier(&req.node_uuid, worktree)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        if node.queue_reservation.is_some() {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("node {} already holds a queue_reservation", node.node_uuid),
                "release the existing reservation before admitting again",
            ));
        }
        let target_wt = req.worktree_uuid.clone().or_else(|| agent.worktree_uuid.clone());
        let holder_ok = match (agent.worktree_uuid.as_deref(), target_wt.as_deref()) {
            (Some(bound), Some(req_wt)) if bound != req_wt => false,
            (_, Some(req_wt)) => match self.state.worktree_bindings.get(req_wt) {
                Some(holder) => holder == &agent.agent_uuid,
                None => true,
            },
            _ => true,
        };
        transition_agent(
            agent.state,
            AgentEvent::EnqueueNode,
            &AgentTransitionContext { worktree_exclusive_holder_matches: holder_ok, ..Default::default() },
        )?;
        let expected_attempt = node.attempt;
        node.queue_reservation =
            Some(QueueReservation { agent_uuid: agent.agent_uuid.clone(), admission_id: req.admission_id.clone() });
        node.revision = node.revision.saturating_add(1);
        agent.node_queue.push(QueueEntry {
            node_uuid: node.node_uuid.clone(),
            admission_id: req.admission_id,
            expected_attempt,
        });
        if let Some(wt) = target_wt {
            agent.worktree_uuid = Some(wt.clone());
            self.state.worktree_bindings.insert(wt, agent.agent_uuid.clone());
        }
        agent.revision = agent.revision.saturating_add(1);
        let receipt =
            AdmissionReceipt { node_revision: node.revision, agent_revision: agent.revision, expected_attempt };
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_dispatch_start(&mut self, req: DispatchStartTx) -> Result<DispatchStartReceipt, RpcError> {
        self.validate_decision_cursors()?;
        self.check_handoff_barrier(&req.node_uuid, None)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let membership = agent.node_queue.iter().filter(|e| e.node_uuid == node.node_uuid).count();
        let head_ok = agent.node_queue.first().is_some_and(|e| {
            e.node_uuid == node.node_uuid && e.admission_id == req.admission_id && e.expected_attempt == node.attempt
        });
        let reservation_ok = node
            .queue_reservation
            .as_ref()
            .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == req.admission_id);
        let node_tr = transition_node(
            node.state,
            NodeEvent::Activate,
            &NodeTransitionContext {
                queue_head_matches: head_ok,
                queue_entry_token_matches: head_ok && reservation_ok,
                agent_ready_or_idle: matches!(agent.state, AgentState::Ready | AgentState::Idle),
                queue_membership_count: membership,
                ..Default::default()
            },
        )?;
        let agent_tr = transition_agent(
            agent.state,
            AgentEvent::DispatchStart,
            &AgentTransitionContext { queue_entry_token_matches: head_ok && reservation_ok, ..Default::default() },
        )?;
        let old_attempt = node.attempt;
        node.state = node_tr.next_state;
        if node_tr.increment_attempt {
            node.attempt = node.attempt.saturating_add(1);
            self.advance_run_attempt(&node, old_attempt)?;
        }
        node.revision = node.revision.saturating_add(1);
        agent.state = agent_tr.next_state;
        if let Some(head) = agent.node_queue.first_mut() {
            head.expected_attempt = node.attempt;
        }
        agent.revision = agent.revision.saturating_add(1);
        let receipt = DispatchStartReceipt {
            node_revision: node.revision,
            agent_revision: agent.revision,
            attempt: node.attempt,
        };
        self.state.nodes.insert(node.node_uuid.clone(), node.clone());
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_batch_launch_intent(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        agent_uuid: Option<&str>,
        attempt: u32,
        reserved_terminal_id: &str,
        now_ms: u64,
    ) -> Result<BatchRecord, RpcError> {
        if reserved_terminal_id.trim().is_empty() {
            return Err(RpcError::invalid_params("reserved_terminal_id must not be blank"));
        }
        let current = self.state.batches.get(scope)?.clone();
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        let label = item.task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| node_uuid.to_string());
        if item.state != BatchItemState::Pending {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("batch item {label} is not pending"),
                "inspect the batch record before launching",
            ));
        }
        if item.agent_uuid.as_deref() != agent_uuid {
            return Err(RpcError::invalid_params("batch launch agent does not match committed binding"));
        }
        if !self.state.nodes.contains_key(node_uuid) {
            return Err(not_found("node", node_uuid));
        }
        if let Some(agent_uuid) = agent_uuid
            && !matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. })
        {
            let agent = self.state.agents.get(agent_uuid).ok_or_else(|| not_found("agent", agent_uuid))?;
            if agent.worktree_uuid.as_deref() != item.worktree_uuid.as_deref() {
                return Err(RpcError::new(
                    KIND_RESERVATION_CONFLICT,
                    format!("agent {agent_uuid} worktree binding does not match batch item {label}"),
                    "inspect worktree bindings before launching",
                ));
            }
        }
        let is_reuse = matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::To { .. });
        let duplicate_address = self
            .state
            .batches
            .records
            .values()
            .flat_map(|record| record.items.iter())
            .any(|other| {
                other.reserved_terminal_id.as_deref() == Some(reserved_terminal_id)
                    && !(is_reuse
                        && agent_uuid.is_some()
                        && other.agent_uuid.as_deref() == agent_uuid
                        && other.state != BatchItemState::Unknown)
            });
        if duplicate_address {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("reserved terminal {reserved_terminal_id} is already attached to a batch item"),
                "reserve a fresh terminal id",
            ));
        }
        let record = self.state.batches.get_mut(scope)?;
        let target = record
            .items
            .iter_mut()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .expect("batch item resolved from immutable record");
        target.reserved_terminal_id = Some(reserved_terminal_id.to_string());
        target.state = BatchItemState::Unknown;
        target.attempt = Some(attempt);
        target.stage = Some("external_start".into());
        target.reason = Some("external start outcome pending reconciliation".into());
        record.recompute_status(now_ms);
        record.status = BatchStatus::InProgress;
        Ok(record.clone())
    }

    pub fn tx_batch_launch_started(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        attempt: u32,
        terminal: &str,
        parent_terminal: Option<&str>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let current = self.state.batches.get(scope)?;
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        if item.state != BatchItemState::Unknown || item.attempt != Some(attempt) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("batch item {node_uuid} does not have an outstanding launch for attempt {attempt}"),
                "persist the launch intent before binding its terminal",
            ));
        }
        let is_command = matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. });
        let Some(run) = self.state.runs.values_mut().find(|run| run.node_uuid == node_uuid && run.attempt == attempt)
        else {
            if is_command {
                return Ok(());
            }
            return Err(not_found("run", &format!("{node_uuid}:{attempt}")));
        };
        if let Some(existing) = run.terminal.as_deref()
            && existing != terminal
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!(
                    "run for node {node_uuid} attempt {attempt} is already bound to terminal {existing}, not {terminal}"
                ),
                "inspect the launch record before retrying",
            ));
        }
        let terminal_changed = run.terminal.as_deref() != Some(terminal);
        let parent_changed =
            parent_terminal.is_some() && run.parent_terminal.as_deref() != parent_terminal;
        run.terminal = Some(terminal.to_string());
        if parent_terminal.is_some() {
            run.parent_terminal = parent_terminal.map(str::to_string);
        }
        run.updated_ms = now_ms;
        if terminal_changed || parent_changed {
            run.revision = run.revision.saturating_add(1);
        }
        Ok(())
    }

    pub fn tx_batch_launch_finish(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        outcome: BatchItemState,
        attempt: Option<u32>,
        reason: Option<String>,
        now_ms: u64,
    ) -> Result<BatchRecord, RpcError> {
        if outcome == BatchItemState::Pending {
            return Err(RpcError::invalid_params("batch launch outcome cannot be pending"));
        }
        let current = self.state.batches.get(scope)?.clone();
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .cloned()
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        let label = item.task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| node_uuid.to_string());
        if outcome != BatchItemState::Unknown && item.state == outcome {
            return Ok(current);
        }
        match outcome {
            BatchItemState::Started | BatchItemState::Unknown if item.state != BatchItemState::Unknown => {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("batch item {label} has no persisted launch intent"),
                    "persist the launch intent before finishing it",
                ));
            }
            BatchItemState::Failed if !matches!(item.state, BatchItemState::Pending | BatchItemState::Unknown) => {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("batch item {label} cannot fail from state {:?}", item.state),
                    "inspect the batch record",
                ));
            }
            _ => {}
        }
        if outcome == BatchItemState::Unknown
            && item.reason.as_deref() == reason.as_deref()
            && current.status != BatchStatus::InProgress
        {
            return Ok(current);
        }
        let reserved = item.reserved_terminal_id.clone();
        if matches!(outcome, BatchItemState::Started | BatchItemState::Unknown)
            && reserved.as_deref().is_none_or(|address| address.trim().is_empty())
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("batch item {label} has no reserved terminal address"),
                "persist the launch intent before finishing it",
            ));
        }
        let node_uuid = item.node_uuid.clone().ok_or_else(|| {
            RpcError::new(
                KIND_STALE_INTENT,
                format!("batch item {label} has no node binding"),
                "inspect the batch record",
            )
        })?;
        let agent_uuid = item.agent_uuid.clone();
        if !self.state.nodes.contains_key(&node_uuid) {
            return Err(not_found("node", &node_uuid));
        }
        if let Some(agent_uuid) = agent_uuid.as_deref()
            && !self.state.agents.contains_key(agent_uuid)
        {
            return Err(not_found("agent", agent_uuid));
        }
        let is_command = matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. });
        let reuses_worktree =
            matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::To { .. });
        let mut recorded_attempt = attempt;
        match outcome {
            BatchItemState::Started if is_command => {
                let mut node = self.state.nodes.get(&node_uuid).expect("node checked above").clone();
                // A fast command can finish before the launch intent finishes; its
                // observed exit already moved the Node, so activation is skipped.
                if node.state == NodeState::Ready {
                    let transition = transition_node(
                        node.state,
                        crate::orchestration::core_sm::NodeEvent::Activate,
                        &crate::orchestration::core_sm::NodeTransitionContext {
                            queue_head_matches: true,
                            queue_entry_token_matches: true,
                            agent_ready_or_idle: true,
                            queue_membership_count: 1,
                            ..Default::default()
                        },
                    )?;
                    let old_attempt = node.attempt;
                    node.state = transition.next_state;
                    if transition.increment_attempt {
                        node.attempt = node.attempt.saturating_add(1);
                        recorded_attempt = Some(node.attempt);
                        self.advance_run_attempt(&node, old_attempt)?;
                        if let Some(run) = self
                            .state
                            .runs
                            .values_mut()
                            .find(|run| run.node_uuid == node_uuid && run.attempt == node.attempt)
                        {
                            run.terminal = reserved.clone();
                            run.revision = run.revision.saturating_add(1);
                        }
                    }
                    node.revision = node.revision.saturating_add(1);
                    self.state.nodes.insert(node_uuid.clone(), node.clone());
                    let prev_result = self.state.deterministic_results.get(&node_uuid).cloned();
                    self.state.deterministic_results.insert(
                        node_uuid.to_string(),
                        crate::orchestration::run::DeterministicResult {
                            ended: false,
                            outcome: "running".into(),
                            termination_reason: None,
                            exit_code: None,
                            duration_ms: None,
                            output_summary: None,
                            failure_reason: None,
                            stdout_path: prev_result.as_ref().and_then(|r| r.stdout_path.clone()),
                            stderr_path: prev_result.as_ref().and_then(|r| r.stderr_path.clone()),
                            stdout_summary: None,
                            stderr_summary: None,
                            stdout_truncated: None,
                            stderr_truncated: None,
                            cwd: prev_result.as_ref().and_then(|r| r.cwd.clone()),
                            env_keys: prev_result.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
                        },
                    );
                } else if node.attempt > 0 && attempt == Some(0) {
                    recorded_attempt = Some(node.attempt);
                }
            }
            BatchItemState::Started => {
                let (Some(agent_uuid), Some(reserved)) = (agent_uuid.as_deref(), reserved) else {
                    return Err(RpcError::new(
                        KIND_STALE_INTENT,
                        format!("batch item {label} has no agent binding"),
                        "inspect the batch record",
                    ));
                };
                if let Some(run) = self
                    .state
                    .runs
                    .values()
                    .find(|run| run.node_uuid == node_uuid && attempt.is_none_or(|a| run.attempt == a))
                {
                    if run.run_id == run.node_uuid
                        || run.run_id == run.agent_uuid
                        || run.node_uuid == run.agent_uuid
                    {
                        return Err(RpcError::new(
                            KIND_RESERVATION_CONFLICT,
                            format!("batch item {label} identities must be pairwise distinct"),
                            "allocate unique run, node, and agent UUIDs",
                        ));
                    }
                    if run.agent_uuid != agent_uuid {
                        return Err(RpcError::new(
                            KIND_RESERVATION_CONFLICT,
                            format!(
                                "run {} references agent {}, not batch item agent {agent_uuid}",
                                run.run_id, run.agent_uuid
                            ),
                            "inspect batch and run identity bindings",
                        ));
                    }
                    if let Some(bound_terminal) = run.terminal.as_deref()
                        && bound_terminal != reserved.as_str()
                    {
                        return Err(RpcError::new(
                            KIND_RESERVATION_CONFLICT,
                            format!(
                                "run {} is bound to terminal {bound_terminal}, not reserved {reserved}",
                                run.run_id
                            ),
                            "inspect launch and terminal bindings",
                        ));
                    }
                }
                let existing = self.state.agents.get(agent_uuid).and_then(|agent| agent.terminal_address.clone());
                if let Some(existing) = existing.as_deref()
                    && existing != reserved.as_str()
                {
                    return Err(RpcError::new(
                        KIND_RESERVATION_CONFLICT,
                        format!("agent {agent_uuid} already references terminal {existing}, not {reserved}"),
                        "inspect agent and terminal bindings",
                    ));
                }
                if existing.is_none() {
                    let agent = self.state.agents.get_mut(agent_uuid).expect("agent checked above");
                    agent.terminal_address = Some(reserved);
                    agent.revision = agent.revision.saturating_add(1);
                }
            }
            BatchItemState::Failed => {
                let worktree_uuid = item.worktree_uuid.clone().or_else(|| item.effective.worktree_uuid.clone());
                if let Some(agent_uuid) = agent_uuid.as_deref()
                    && let Some(worktree) = worktree_uuid.as_deref()
                    && let Some(holder) = self.state.worktree_bindings.get(worktree)
                    && holder != agent_uuid
                {
                    return Err(RpcError::new(
                        KIND_RESERVATION_CONFLICT,
                        format!("worktree {worktree} is held by {holder}, not {agent_uuid}"),
                        "inspect worktree bindings",
                    ));
                }
                match self.state.nodes.get(&node_uuid).expect("node checked above").state {
                    // An observed command terminal result owns the Node; a late failed launch
                    // settlement (for example after a pre-spawn cancel) only closes the item.
                    state
                        if is_command
                            && (state.is_terminal() || state == NodeState::Verifying)
                            && self.state.deterministic_results.get(&node_uuid).is_some_and(|result| result.ended) =>
                    {
                        let node_attempt = self.state.nodes[&node_uuid].attempt;
                        if node_attempt > 0 && attempt == Some(0) {
                            recorded_attempt = Some(node_attempt);
                        }
                    }
                    NodeState::Active | NodeState::Ready => {
                        let node = self.state.nodes.get_mut(&node_uuid).expect("node checked above");
                        let mut changed = false;
                        if node.state == NodeState::Active {
                            node.state = NodeState::Ready;
                            changed = true;
                        }
                        if node.queue_reservation.is_some() {
                            node.queue_reservation = None;
                            changed = true;
                        }
                        if changed {
                            node.revision = node.revision.saturating_add(1);
                        }
                        if is_command {
                            let node = self.state.nodes.get_mut(&node_uuid).expect("node checked above");
                            node.state = NodeState::Failed;
                            node.revision = node.revision.saturating_add(1);
                            let prev_result = self.state.deterministic_results.get(&node_uuid).cloned();
                            self.state.deterministic_results.insert(
                                node_uuid.clone(),
                                crate::orchestration::run::DeterministicResult {
                                    ended: true,
                                    outcome: "failed".into(),
                                    termination_reason: Some("failed".into()),
                                    exit_code: None,
                                    duration_ms: None,
                                    output_summary: None,
                                    failure_reason: Some(reason.clone().unwrap_or_else(|| "start_failed".into())),
                                    stdout_path: prev_result.as_ref().and_then(|r| r.stdout_path.clone()),
                                    stderr_path: prev_result.as_ref().and_then(|r| r.stderr_path.clone()),
                                    stdout_summary: None,
                                    stderr_summary: None,
                                    stdout_truncated: None,
                                    stderr_truncated: None,
                                    cwd: prev_result.as_ref().and_then(|r| r.cwd.clone()),
                                    env_keys: prev_result.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
                                },
                            );
                        }
                    }
                    state => {
                        return Err(RpcError::new(
                            KIND_INVALID_TRANSITION,
                            format!("node {node_uuid} is {} and cannot release a failed launch", state.name()),
                            "inspect node state",
                        ));
                    }
                }
                if let Some(agent_uuid) = agent_uuid.as_deref() {
                    let agent = self.state.agents.get_mut(agent_uuid).expect("agent checked above");
                    let mut changed = false;
                    let before = agent.node_queue.len();
                    agent.node_queue.retain(|entry| entry.node_uuid != node_uuid);
                    if agent.node_queue.len() != before {
                        changed = true;
                    }
                    if !reuses_worktree && agent.worktree_uuid.take().is_some() {
                        changed = true;
                    }
                    if agent.state == AgentState::Active {
                        agent.state = AgentState::Idle;
                        changed = true;
                    }
                    if !reuses_worktree
                        && let Some(reserved) = reserved.as_deref()
                        && agent.terminal_address.as_deref() == Some(reserved)
                    {
                        agent.terminal_address = None;
                        changed = true;
                    }
                    if changed {
                        agent.revision = agent.revision.saturating_add(1);
                    }
                    if !reuses_worktree
                        && let Some(worktree) = worktree_uuid.as_deref()
                        && self.state.worktree_bindings.get(worktree).is_some_and(|holder| holder == agent_uuid)
                    {
                        self.state.worktree_bindings.remove(worktree);
                    }
                }
            }
            BatchItemState::Unknown => {}
            BatchItemState::Pending => unreachable!("pending outcome rejected above"),
        }
        let record = self.state.batches.get_mut(scope)?;
        let target = record
            .items
            .iter_mut()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid.as_str()))
            .expect("batch item resolved from immutable record");
        target.state = outcome;
        if let Some(attempt) = recorded_attempt {
            target.attempt = Some(attempt);
        }
        target.stage = Some("external_start".into());
        target.reason = reason;
        record.recompute_status(now_ms);
        Ok(record.clone())
    }

    pub fn tx_queue_removal_or_head_ended(&mut self, req: QueueRemovalTx) -> Result<QueueRemovalReceipt, RpcError> {
        self.validate_decision_cursors()?;
        self.check_handoff_barrier(&req.node_uuid, None)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let pos = agent.node_queue.iter().position(|e| {
            e.node_uuid == req.node_uuid
                && e.admission_id == req.admission_id
                && e.expected_attempt == req.expected_attempt
        });
        let Some(index) = pos else {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "queue removal token does not match any entry on Agent queue",
                "ignore stale intent without mutating Node or Agent",
            ));
        };
        let reservation_ok = node
            .queue_reservation
            .as_ref()
            .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == req.admission_id);
        if !reservation_ok {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "Node queue_reservation does not match queue entry token",
                "ignore stale intent without mutating Node or Agent",
            ));
        }
        let removing_head = index == 0;
        let event = if req.head_ended && removing_head { AgentEvent::HeadEnded } else { AgentEvent::RemoveQueuedNode };
        let agent_tr = transition_agent(
            agent.state,
            event,
            &AgentTransitionContext { queue_entry_token_matches: true, removing_head, ..Default::default() },
        )?;
        agent.node_queue.remove(index);
        agent.state = agent_tr.next_state;
        agent.revision = agent.revision.saturating_add(1);
        node.queue_reservation = None;
        node.revision = node.revision.saturating_add(1);
        let receipt = QueueRemovalReceipt {
            node_revision: node.revision,
            agent_revision: agent.revision,
            agent_state: agent.state,
            removed_head: removing_head,
        };
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_agent_exit(&mut self, req: AgentExitTx) -> Result<AgentExitReceipt, RpcError> {
        self.validate_decision_cursors()?;
        if self.state.handoffs.values().any(|h| h.blocks_reconciliation(&req.agent_uuid)) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff holds an agent barrier",
                "finish or recover the handoff",
            ));
        }
        if !matches!(req.event, AgentEvent::Retire | AgentEvent::RuntimeFailed) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("tx_agent_exit does not accept event {}", req.event.name()),
                "use Retire or RuntimeFailed",
            ));
        }
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let agent_tr = transition_agent(agent.state, req.event, &AgentTransitionContext::default())?;
        if req.event == AgentEvent::Retire {
            crate::orchestration::core_sm::retire_proven_idle(agent.state, agent.node_queue.len())?;
        }
        let head = agent.node_queue.first().cloned();
        let mut updated_nodes = Vec::new();
        let mut released_nodes = Vec::new();
        for entry in &agent.node_queue {
            let Some(existing) = self.state.nodes.get(&entry.node_uuid) else { continue };
            if existing
                .queue_reservation
                .as_ref()
                .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == entry.admission_id)
            {
                let mut node = existing.clone();
                node.queue_reservation = None;
                node.revision = node.revision.saturating_add(1);
                released_nodes.push(node.node_uuid.clone());
                updated_nodes.push(node);
            }
        }
        let executor_lost_key = if agent_tr.emit_executor_lost_for_head
            && let Some(h) = head
        {
            let key = format!("executor_lost:{}:{}:{}", h.node_uuid, h.expected_attempt, agent.agent_uuid);
            self.enqueue_intent(
                key.clone(),
                OutboxIntentKind::ExecutorLost { node_uuid: h.node_uuid, expected_attempt: h.expected_attempt },
            );
            Some(key)
        } else {
            None
        };
        let retention_intent_key = if agent_tr.ensure_retention_intent
            && let Some(wt) = agent.worktree_uuid.clone()
        {
            let pair = (agent.agent_uuid.clone(), wt.clone());
            agent.worktree_retention_intent_key = Some(pair.clone());
            let key = format!("worktree_retain:{}:{wt}", agent.agent_uuid);
            self.enqueue_intent(
                key,
                OutboxIntentKind::WorktreeRetain { agent_uuid: agent.agent_uuid.clone(), worktree_uuid: wt },
            );
            Some(pair)
        } else {
            None
        };
        if let Some(wt) = agent.worktree_uuid.as_deref()
            && self.state.worktree_bindings.get(wt).is_some_and(|h| h == &agent.agent_uuid)
        {
            self.state.worktree_bindings.remove(wt);
        }
        agent.node_queue.clear();
        agent.state = agent_tr.next_state;
        agent.revision = agent.revision.saturating_add(1);
        for node in updated_nodes {
            self.state.nodes.insert(node.node_uuid.clone(), node);
        }
        let receipt = AgentExitReceipt {
            agent_revision: agent.revision,
            agent_state: agent.state,
            released_nodes,
            executor_lost_key,
            retention_intent_key,
        };
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }
}
