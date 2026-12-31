use super::*;

impl CoreStore {
    pub fn enqueue_intent(&mut self, idempotency_key: String, kind: OutboxIntentKind) -> bool {
        if self.state.outbox.contains_key(&idempotency_key) {
            return false;
        }
        self.state.outbox.insert(
            idempotency_key.clone(),
            OutboxIntent { idempotency_key, kind, status: OutboxStatus::Pending, attempts: 0, last_error: None },
        );
        true
    }

    pub fn apply_pending_outbox(&mut self) -> OutboxReplayReport {
        let keys: Vec<String> = self
            .state
            .outbox
            .iter()
            .filter(|(_, i)| i.status == OutboxStatus::Pending)
            .map(|(k, _)| k.clone())
            .collect();
        let mut report = OutboxReplayReport::default();
        for key in keys {
            let kind = self.state.outbox[&key].kind.clone();
            let outcome = match kind {
                OutboxIntentKind::ExecutorLost { node_uuid, expected_attempt } => {
                    if self.state.handoffs.values().any(|h| {
                        h.record.phase != crate::orchestration::handoff::HandoffPhase::Failed
                            && h.record.request.node_uuid.as_deref() == Some(node_uuid.as_str())
                            && (expected_attempt == h.attempt || expected_attempt.checked_add(1) == Some(h.attempt))
                            && key
                                == format!(
                                    "executor_lost:{node_uuid}:{expected_attempt}:{}",
                                    h.record.request.source_agent_uuid.as_deref().unwrap_or("")
                                )
                    }) {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    }
                    let updated = match self.state.nodes.get(&node_uuid).cloned() {
                        Some(mut node) if node.state == NodeState::Active && node.attempt == expected_attempt => {
                            let old_attempt = node.attempt;
                            let tr = transition_node(
                                node.state,
                                NodeEvent::ExecutorLost,
                                &NodeTransitionContext { queue_entry_token_matches: true, ..Default::default() },
                            )
                            .expect("Active + matching token permits ExecutorLost");
                            node.state = tr.next_state;
                            if tr.increment_attempt {
                                node.attempt = node.attempt.saturating_add(1);
                            }
                            node.queue_reservation = None;
                            node.revision = node.revision.saturating_add(1);
                            Some((node, old_attempt))
                        }
                        _ => None,
                    };
                    match updated {
                        Some((node, old_attempt)) => match self.advance_run_attempt(&node, old_attempt) {
                            Ok(()) => {
                                self.state.nodes.insert(node.node_uuid.clone(), node);
                                Ok(OutboxStatus::Applied)
                            }
                            Err(error) => Err(error.kind),
                        },
                        None => Err(KIND_STALE_INTENT.to_string()),
                    }
                }
                OutboxIntentKind::RemoveQueuedNode { agent_uuid, node_uuid, admission_id, expected_attempt } => {
                    let (Some(node_rev), Some(agent_rev)) = (
                        self.state.nodes.get(&node_uuid).map(|n| n.revision),
                        self.state.agents.get(&agent_uuid).map(|a| a.revision),
                    ) else {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    };
                    match self.tx_queue_removal_or_head_ended(QueueRemovalTx {
                        node_uuid,
                        expected_node_revision: node_rev,
                        agent_uuid,
                        expected_agent_revision: agent_rev,
                        admission_id,
                        expected_attempt,
                        head_ended: false,
                    }) {
                        Ok(_) => Ok(OutboxStatus::Applied),
                        Err(e) => Err(e.kind),
                    }
                }
                OutboxIntentKind::HeadEnded { agent_uuid, node_uuid, admission_id, expected_attempt } => {
                    let (Some(node_rev), Some(agent_rev)) = (
                        self.state.nodes.get(&node_uuid).map(|n| n.revision),
                        self.state.agents.get(&agent_uuid).map(|a| a.revision),
                    ) else {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    };
                    match self.tx_queue_removal_or_head_ended(QueueRemovalTx {
                        node_uuid,
                        expected_node_revision: node_rev,
                        agent_uuid,
                        expected_agent_revision: agent_rev,
                        admission_id,
                        expected_attempt,
                        head_ended: true,
                    }) {
                        Ok(_) => Ok(OutboxStatus::Applied),
                        Err(e) => Err(e.kind),
                    }
                }
                OutboxIntentKind::DeliverMessage { group_uuid, message_id, recipient_agent_uuid, history_ref: _ } => {
                    match self.state.agents.get_mut(&recipient_agent_uuid) {
                        Some(agent) => {
                            let entry = format!("{group_uuid}:{message_id}");
                            if !agent.inbox.contains(&entry) {
                                agent.inbox.push(entry);
                                agent.revision = agent.revision.saturating_add(1);
                            }
                            Ok(OutboxStatus::Applied)
                        }
                        None => Err(KIND_STALE_INTENT.to_string()),
                    }
                }
                OutboxIntentKind::WorktreeRetain { .. } => Ok(OutboxStatus::Applied),
            };
            match outcome {
                Ok(status) => {
                    self.mark_intent(&key, status, None);
                    report.applied += 1;
                }
                Err(reason) => {
                    self.mark_intent(&key, OutboxStatus::Stale, Some(reason));
                    report.stale += 1;
                }
            }
        }
        report
    }

    fn mark_intent(&mut self, key: &str, status: OutboxStatus, last_error: Option<String>) {
        if let Some(intent) = self.state.outbox.get_mut(key) {
            intent.attempts = intent.attempts.saturating_add(1);
            intent.status = status;
            intent.last_error = last_error;
        }
    }

    pub fn reconcile_startup(&mut self, live_agent_uuids: &BTreeSet<String>) -> Result<ReconciliationReport, RpcError> {
        let agents: Vec<AgentRow> = self.state.agents.values().cloned().collect();
        validate_parent_tree(&agents)?;
        for (wt, holder) in &self.state.worktree_bindings {
            if !self.state.agents.contains_key(holder) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("worktree {wt} references missing holder agent {holder}"),
                    "stop startup reconciliation in recovery barrier and inspect core-state.json",
                ));
            }
        }
        let dead_holders: Vec<(String, u64)> = self
            .state
            .agents
            .values()
            .filter(|a| {
                matches!(a.state, AgentState::Ready | AgentState::Idle | AgentState::Active)
                    && !self.state.handoffs.values().any(|h| h.blocks_reconciliation(&a.agent_uuid))
                    && a.terminal_address.is_some()
                    && !live_agent_uuids.contains(&a.agent_uuid)
            })
            .map(|a| (a.agent_uuid.clone(), a.revision))
            .collect();
        let mut failed_dead_holders = Vec::new();
        for (agent_uuid, revision) in dead_holders {
            self.tx_agent_exit(AgentExitTx {
                agent_uuid: agent_uuid.clone(),
                expected_agent_revision: revision,
                event: AgentEvent::RuntimeFailed,
            })?;
            failed_dead_holders.push(agent_uuid);
        }
        let outbox = self.apply_pending_outbox();
        let _ = self.reconcile_role_switch_intents();
        Ok(ReconciliationReport { failed_dead_holders, outbox })
    }
}
