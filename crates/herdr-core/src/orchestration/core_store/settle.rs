use super::*;
use crate::orchestration::core_sm::KIND_DECISION_PENDING;
use crate::orchestration::run::{
    AcceptancePhase, Edge, EntityRevisions, Outcome, SettlementRecord, acceptance_commands_digest, trim_history,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettleLiveTx {
    pub run_uuid: String,
    pub attempt: u32,
    pub expected_run_revision: u64,
    pub expected_node_revision: u64,
    pub expected_agent_revision: u64,
    pub acceptance_id: String,
    pub terminal_address: String,
    pub workspace_id: String,
    pub workspace_generation: u64,
    pub session_digest: String,
    pub binding_snapshot_digest: String,
    pub settled_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettleLiveReceipt {
    pub settlement_id: String,
    pub run_revision: u64,
    pub node_revision: u64,
    pub agent_revision: u64,
}

impl CoreStore {
    pub fn tx_settle_live(&mut self, req: SettleLiveTx) -> Result<SettleLiveReceipt, RpcError> {
        let Some(run) = self.state.runs.get(&req.run_uuid).cloned() else {
            return Err(not_found("run", &req.run_uuid));
        };
        if run.attempt != req.attempt {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_RUN_NOT_ACTIVE,
                format!("run {} attempt {} is not the requested attempt {}", run.run_id, run.attempt, req.attempt),
                "inspect the current attempt before settling",
            ));
        }
        if let Some(settlement) = &run.settlement {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_ALREADY_SETTLED,
                format!(
                    "run {} attempt {} is already settled by {}",
                    run.run_id, run.attempt, settlement.settlement_id
                ),
                "read the existing settlement instead of advancing the attempt again",
            ));
        }
        let Some(node) = self.state.nodes.get(&run.node_uuid).cloned() else {
            return Err(not_found("node", &run.node_uuid));
        };
        let Some(agent) = self.state.agents.get(&run.agent_uuid).cloned() else {
            return Err(not_found("agent", &run.agent_uuid));
        };
        if node.node_uuid != run.node_uuid
            || agent.agent_uuid != run.agent_uuid
            || node.attempt != run.attempt
            || node.node_uuid == agent.agent_uuid
        {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!(
                    "run {} does not match node {} attempt {} and agent {}",
                    run.run_id, node.node_uuid, node.attempt, agent.agent_uuid
                ),
                "reload the current Run, Node, and Agent binding",
            ));
        }
        if run.revision != req.expected_run_revision {
            return Err(revision_conflict("run", &run.run_id, req.expected_run_revision, run.revision));
        }
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        if node.state != NodeState::Active {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_NODE_NOT_ACTIVE,
                format!("node {} is {} and cannot be settled live", node.node_uuid, node.state.name()),
                "settle only an active Node",
            ));
        }
        if agent.state != AgentState::Active {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_AGENT_NOT_ACTIVE,
                format!("agent {} is {} and cannot be settled live", agent.agent_uuid, agent.state.name()),
                "settle only an active Agent",
            ));
        }
        let Some(acceptance) = run.acceptance_record.as_ref() else {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_ACCEPTANCE_NOT_RECORDED,
                format!("run {} attempt {} has no attempt acceptance record", run.run_id, run.attempt),
                "run independent acceptance before settling",
            ));
        };
        if acceptance.acceptance_id != req.acceptance_id {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_ACCEPTANCE_NOT_RECORDED,
                format!(
                    "run {} attempt {} has no acceptance record {}",
                    run.run_id, run.attempt, req.acceptance_id
                ),
                "read the current acceptance id before settling",
            ));
        }
        if let Err(why) = acceptance.validate() {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_ACCEPTANCE_STALE,
                format!("run {} acceptance record is invalid: {why}", run.run_id),
                "record a fresh independent acceptance for the current attempt",
            ));
        }
        if acceptance.commands_digest != acceptance_commands_digest(&run.acceptance) {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_ACCEPTANCE_STALE,
                format!("run {} acceptance commands digest is stale", run.run_id),
                "record a fresh independent acceptance for the current commands",
            ));
        }
        match acceptance.phase {
            AcceptancePhase::Passed => {}
            AcceptancePhase::Accepting => {
                return Err(RpcError::new(
                    crate::orchestration::run::KIND_ACCEPTANCE_NOT_PASSED,
                    format!("run {} acceptance is still accepting", run.run_id),
                    "wait for the acceptance phase to become passed",
                ));
            }
            AcceptancePhase::Rejected => {
                return Err(RpcError::new(
                    crate::orchestration::run::KIND_ACCEPTANCE_REJECTED,
                    format!("run {} acceptance was rejected", run.run_id),
                    "record a fresh independent acceptance for the current attempt",
                ));
            }
            AcceptancePhase::Interrupted => {
                return Err(RpcError::new(
                    crate::orchestration::run::KIND_ACCEPTANCE_INTERRUPTED,
                    format!("run {} acceptance was interrupted", run.run_id),
                    "record a fresh independent acceptance for the current attempt",
                ));
            }
        }
        if acceptance.binding_snapshot_digest != req.binding_snapshot_digest {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!("run {} acceptance binding digest no longer matches", run.run_id),
                "re-read the live binding before settling",
            ));
        }
        let queue_index = match (node.queue_reservation.as_ref(), agent.node_queue.len()) {
            (None, 0) => None,
            (Some(reservation), 1) => {
                let entry = &agent.node_queue[0];
                if entry.node_uuid != node.node_uuid
                    || entry.expected_attempt != node.attempt
                    || reservation.agent_uuid != agent.agent_uuid
                    || reservation.admission_id != entry.admission_id
                {
                    return Err(RpcError::new(
                        crate::orchestration::run::KIND_QUEUE_CONFLICT,
                        format!("agent {} queue does not uniquely match the settled attempt", agent.agent_uuid),
                        "remove unrelated queue work before settling",
                    ));
                }
                Some(0)
            }
            _ => {
                return Err(RpcError::new(
                    crate::orchestration::run::KIND_QUEUE_CONFLICT,
                    format!("agent {} queue and node reservation do not uniquely match", agent.agent_uuid),
                    "leave the queue empty or with one matching attempt entry before settling",
                ));
            }
        };
        if node.decision_cursor.is_some() {
            return Err(RpcError::new(
                KIND_DECISION_PENDING,
                format!("node {} has an unresolved decision cursor", node.node_uuid),
                "answer the current decision question before settling",
            ));
        }
        if run.bound_pid.is_none() || run.bound_started_ms.is_none() {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_TERMINAL_NOT_LIVE,
                format!("run {} has no live terminal binding", run.run_id),
                "settle only an attempt whose terminal is still live",
            ));
        }
        if run.terminal.as_deref() != Some(req.terminal_address.as_str()) {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!("run {} terminal binding does not match", run.run_id),
                "re-read the live terminal binding before settling",
            ));
        }
        if run.workspace_id.as_deref() != Some(req.workspace_id.as_str()) {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!("run {} workspace binding does not match", run.run_id),
                "re-read the worktree binding before settling",
            ));
        }
        if let Some(worktree) = self.state.worktrees.get(&req.workspace_id)
            && worktree.generation != req.workspace_generation
        {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!(
                    "run {} workspace {} generation mismatch: expected {}, found {}",
                    run.run_id, req.workspace_id, req.workspace_generation, worktree.generation
                ),
                "re-read the worktree binding before settling",
            ));
        }
        if req.terminal_address.trim().is_empty()
            || req.workspace_id.trim().is_empty()
            || req.session_digest.trim().is_empty()
        {
            return Err(RpcError::new(
                crate::orchestration::run::KIND_BINDING_MISMATCH,
                format!("run {} settlement binding is incomplete", run.run_id),
                "provide the current terminal, workspace, and session digests",
            ));
        }

        let node_transition = transition_node(
            node.state,
            NodeEvent::SettleLive,
            &NodeTransitionContext { settle_live_allowed: true, ..Default::default() },
        )?;
        let agent_transition = transition_agent(
            agent.state,
            AgentEvent::SettleLive,
            &AgentTransitionContext { settle_live_allowed: true, ..Default::default() },
        )?;
        if node_transition.next_state != NodeState::Completed || agent_transition.next_state != AgentState::Idle {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("run {} live settlement did not reach the required terminal states", run.run_id),
                "inspect the Node and Agent states before settling",
            ));
        }
        let before = EntityRevisions { run: run.revision, node: node.revision, agent: agent.revision };
        let after = EntityRevisions {
            run: before
                .run
                .checked_add(1)
                .ok_or_else(|| RpcError::new(KIND_INVALID_TRANSITION, "run revision overflow", "inspect the run"))?,
            node: before
                .node
                .checked_add(1)
                .ok_or_else(|| RpcError::new(KIND_INVALID_TRANSITION, "node revision overflow", "inspect the node"))?,
            agent: before
                .agent
                .checked_add(1)
                .ok_or_else(|| RpcError::new(KIND_INVALID_TRANSITION, "agent revision overflow", "inspect the agent"))?,
        };
        let settlement = SettlementRecord {
            settlement_id: crate::orchestration::run::settlement_id_for(
                &run.run_id,
                run.attempt,
                &acceptance.acceptance_id,
                &before,
                &req.terminal_address,
                req.workspace_generation,
            ),
            run_uuid: run.run_id.clone(),
            attempt: run.attempt,
            node_uuid: node.node_uuid.clone(),
            agent_uuid: agent.agent_uuid.clone(),
            acceptance_id: acceptance.acceptance_id.clone(),
            acceptance_record_digest: acceptance.digest(),
            before,
            after,
            node_before: node.state,
            node_after: node_transition.next_state,
            agent_before: agent.state,
            agent_after: agent_transition.next_state,
            terminal_address: req.terminal_address.clone(),
            workspace_id: req.workspace_id.clone(),
            workspace_generation: req.workspace_generation,
            session_digest: req.session_digest.clone(),
            binding_snapshot_digest: req.binding_snapshot_digest.clone(),
            settled_ms: req.settled_ms,
        };
        settlement.validate().map_err(|why| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("run {} settlement record is invalid: {why}", run.run_id),
                "inspect the settlement transaction inputs",
            )
        })?;

        let mut next_node = node;
        next_node.state = node_transition.next_state;
        next_node.revision = after.node;
        next_node.queue_reservation = None;
        next_node.wait = None;
        next_node.park_cause = None;
        next_node.decision_cursor = None;
        let mut next_agent = agent;
        if let Some(index) = queue_index {
            next_agent.node_queue.remove(index);
        }
        next_agent.state = agent_transition.next_state;
        next_agent.revision = after.agent;
        let mut next_run = run;
        next_run.settlement = Some(settlement.clone());
        next_run.revision = after.run;
        next_run.outcome = Some(Outcome::Completed);
        next_run.updated_ms = req.settled_ms;
        next_run.history.push(Edge {
            event: NodeEvent::SettleLive,
            from: Some(NodeState::Active),
            to: NodeState::Completed,
            skip: false,
            ms: req.settled_ms,
            note: String::new(),
            basis: String::new(),
        });
        trim_history(&mut next_run.history);
        next_run.validate_settlement_state().map_err(|why| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("run {} settled state is invalid: {why}", next_run.run_id),
                "inspect the settlement transaction inputs",
            )
        })?;

        self.state.nodes.insert(next_node.node_uuid.clone(), next_node);
        self.state.agents.insert(next_agent.agent_uuid.clone(), next_agent);
        self.state.runs.insert(next_run.run_id.clone(), next_run);
        Ok(SettleLiveReceipt {
            settlement_id: settlement.settlement_id,
            run_revision: after.run,
            node_revision: after.node,
            agent_revision: after.agent,
        })
    }

    pub fn save_settlement(&self, dir: &std::path::Path) -> Result<(), RpcError> {
        self.state.batches.check_integrity()?;
        self.validate_semantic_handles()?;
        self.validate_node_graph()?;
        self.validate_run_settlements()?;
        self.validate_verifier_assignments()?;
        self.validate_human_attention()?;
        self.validate_sessions()?;
        self.validate_write_scope_requests()?;
        self.validate_shared_scope()?;
        self.validate_repos()?;
        self.validate_worktrees()?;
        self.validate_worktree_file_grants()?;
        std::fs::create_dir_all(dir)
            .map_err(|e| RpcError::internal(format!("cannot create {}: {e}", dir.display())))?;
        let path = dir.join(CORE_STATE_FILE);
        let bytes = serde_json::to_vec_pretty(&self.state)
            .map_err(|e| RpcError::internal(format!("cannot serialize core state: {e}")))?;
        crate::paths::write_atomic(&path, &bytes)
            .map_err(|e| RpcError::internal(format!("cannot write {}: {e}", path.display())))?;
        crate::paths::sync_dir(Some(dir)).map_err(|e| {
            RpcError::new(
                crate::orchestration::run::KIND_COMMIT_UNKNOWN,
                format!("core state {} was renamed but directory sync failed: {e}", path.display()),
                "inspect core-state.json and restart the core before retrying",
            )
        })?;
        Ok(())
    }

    pub fn interrupt_accepting_runs(&mut self, now_ms: u64) -> Result<usize, RpcError> {
        let run_uuids: Vec<String> = self
            .state
            .runs
            .iter()
            .filter(|(_, run)| {
                run.acceptance_record.as_ref().is_some_and(|record| record.phase == AcceptancePhase::Accepting)
            })
            .map(|(run_uuid, _)| run_uuid.clone())
            .collect();
        let mut interrupted = 0;
        for run_uuid in run_uuids {
            let Some(mut run) = self.state.runs.get(&run_uuid).cloned() else { continue };
            let Some(mut record) = run.acceptance_record.clone() else { continue };
            record.phase = AcceptancePhase::Interrupted;
            record.failure_code = Some("interrupted".into());
            let finished_ms = now_ms.max(record.started_ms);
            record.finished_ms = Some(finished_ms);
            run.acceptance_record = Some(record);
            run.updated_ms = finished_ms;
            self.put_run(run)?;
            interrupted += 1;
        }
        Ok(interrupted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::Principal;
    use crate::orchestration::core_sm::{
        AgentRow, AgentWindowMode, NodeKind, NodeRow, QueueEntry, QueueReservation,
    };
    use crate::orchestration::core_store::KIND_REVISION_CONFLICT;
    use crate::orchestration::run::{
        AcceptanceOutcomeRecord, AttemptAcceptance, ClaimSnapshot, CredentialKind, ReclaimPolicy, Run, Survival,
        TaskRef, VerifierIdentity, acceptance_command_digest, acceptance_commands_digest,
    };
    use crate::orchestration::sandbox::EnforcementState;

    fn active_store() -> CoreStore {
        let mut store = CoreStore::empty();
        let node_uuid = "node-live-1".to_string();
        let agent_uuid = "agent-live-1".to_string();
        let run_uuid = "run-live-1".to_string();
        store
            .insert_node(NodeRow {
                node_uuid: node_uuid.clone(),
                handle: "node-live".into(),
                node_kind: NodeKind::Task,
                title: "live node".into(),
                summary: "live node summary".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        store
            .insert_agent(AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle: "worker-live".into(),
                display_name: "live".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: Some("wt-1".into()),
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: Some("t1".into()),
                session: None,
            })
            .unwrap();
        store
            .put_run(Run {
                run_id: run_uuid,
                node_uuid,
                agent_uuid,
                attempt: 1,
                revision: 0,
                reclaim_policy: ReclaimPolicy::WhenDone,
                survival: Survival::EphemeralParent,
                role: "worker".into(),
                work_role: Some("executor".into()),
                task: TaskRef::direct("live-task", None),
                acceptance: vec!["cargo test".into()],
                acceptance_record: None,
                retained_attempts: Vec::new(),
                settlement: None,
                machine: None,
                terminal: Some("t1".into()),
                workspace_id: Some("wt-1".into()),
                repo_id: Some("repo-1".into()),
                claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
                handover_claim_change: None,
                capability_digest: None,
                capability_generation: None,
                bound_pid: Some(4242),
                bound_started_ms: Some(1000),
                parent_terminal: None,
                parent_exited_ms: None,
                handover: None,
                evidence: Default::default(),
                verify: None,
                report: Default::default(),
                last_exit: Default::default(),
                stop_evidence: None,
                outcome: None,
                rounds: Vec::new(),
                chain: None,
                created_ms: 1000,
                updated_ms: 1000,
                history: Vec::new(),
            })
            .unwrap();
        store
    }

    fn passed_acceptance(run: &Run) -> AttemptAcceptance {
        let commands = run.acceptance.clone();
        AttemptAcceptance {
            acceptance_id: "acceptance-1".into(),
            run_uuid: run.run_id.clone(),
            attempt: run.attempt,
            node_uuid: run.node_uuid.clone(),
            verifier: VerifierIdentity {
                principal: Principal::Human("coordinator".into()),
                credential_kind: CredentialKind::CoordinatorToken,
                grant_id: "grant-1".into(),
                identity_digest: "identity-1".into(),
            },
            phase: AcceptancePhase::Passed,
            commands_digest: acceptance_commands_digest(&commands),
            command_count: commands.len() as u32,
            outcomes: commands
                .iter()
                .enumerate()
                .map(|(index, command)| AcceptanceOutcomeRecord {
                    command_index: index as u32,
                    command_digest: acceptance_command_digest(command),
                    exit_code: Some(0),
                    timed_out: false,
                    signal: None,
                    could_not_run: false,
                })
                .collect(),
            failure_code: None,
            head_before: Some("abc123".into()),
            head_after: Some("abc123".into()),
            clean_before: Some(true),
            clean_after: Some(true),
            binding_snapshot_digest: "binding-1".into(),
            started_ms: 100,
            finished_ms: Some(200),
        }
    }

    fn accepted_store() -> CoreStore {
        let mut store = active_store();
        let mut run = store.run_by_uuid("run-live-1").unwrap().clone();
        run.acceptance_record = Some(passed_acceptance(&run));
        store.put_run(run).unwrap();
        store
    }

    fn request() -> SettleLiveTx {
        SettleLiveTx {
            run_uuid: "run-live-1".into(),
            attempt: 1,
            expected_run_revision: 1,
            expected_node_revision: 0,
            expected_agent_revision: 0,
            acceptance_id: "acceptance-1".into(),
            terminal_address: "t1".into(),
            workspace_id: "wt-1".into(),
            workspace_generation: 7,
            session_digest: "session-1".into(),
            binding_snapshot_digest: "binding-1".into(),
            settled_ms: 2000,
        }
    }

    #[test]
    fn settle_live_commits_three_entities_and_persists_without_exit_facts() {
        let mut store = accepted_store();
        let before = serde_json::to_value(store.state()).unwrap();
        let receipt = store.tx_settle_live(request()).unwrap();
        assert_eq!(receipt.run_revision, 2);
        assert_eq!(receipt.node_revision, 1);
        assert_eq!(receipt.agent_revision, 1);
        assert!(!receipt.settlement_id.is_empty());

        let run = store.run_by_uuid("run-live-1").unwrap();
        assert_eq!(run.revision, 2);
        assert_eq!(run.outcome, Some(Outcome::Completed));
        assert_eq!(run.last_exit, crate::orchestration::run::LastExit::default());
        assert_eq!(run.history.last().unwrap().event, NodeEvent::SettleLive);
        let settlement = run.settlement.as_ref().unwrap();
        assert_eq!(settlement.before, EntityRevisions { run: 1, node: 0, agent: 0 });
        assert_eq!(settlement.after, EntityRevisions { run: 2, node: 1, agent: 1 });
        assert_eq!(store.state().nodes["node-live-1"].state, NodeState::Completed);
        assert_eq!(store.state().agents["agent-live-1"].state, AgentState::Idle);
        assert_eq!(store.state().agents["agent-live-1"].terminal_address.as_deref(), Some("t1"));
        assert_eq!(store.state().agents["agent-live-1"].worktree_uuid.as_deref(), Some("wt-1"));
        assert_ne!(serde_json::to_value(store.state()).unwrap(), before);

        let dir = std::env::temp_dir().join(format!("hc-settle-live-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        store.save(&dir).unwrap();
        let reloaded = CoreStore::load(&dir).unwrap();
        assert_eq!(reloaded.run_by_uuid("run-live-1"), store.run_by_uuid("run-live-1"));
        assert_eq!(reloaded.state().nodes["node-live-1"].state, NodeState::Completed);
        assert_eq!(reloaded.state().agents["agent-live-1"].state, AgentState::Idle);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn settle_live_removes_only_the_matching_queue_entry_atomically() {
        let mut store = accepted_store();
        store.state_mut().nodes.get_mut("node-live-1").unwrap().queue_reservation =
            Some(QueueReservation { agent_uuid: "agent-live-1".into(), admission_id: "adm-1".into() });
        store.state_mut().agents.get_mut("agent-live-1").unwrap().node_queue.push(QueueEntry {
            node_uuid: "node-live-1".into(),
            admission_id: "adm-1".into(),
            expected_attempt: 1,
        });
        let receipt = store.tx_settle_live(request()).unwrap();
        assert_eq!(receipt.node_revision, 1);
        assert!(store.state().nodes["node-live-1"].queue_reservation.is_none());
        assert!(store.state().agents["agent-live-1"].node_queue.is_empty());
        assert_eq!(store.state().nodes["node-live-1"].state, NodeState::Completed);
        assert_eq!(store.state().agents["agent-live-1"].state, AgentState::Idle);
    }

    #[test]
    fn settle_live_refusals_leave_the_store_unchanged() {
        let mut store = accepted_store();
        let before = serde_json::to_value(store.state()).unwrap();
        let mut req = request();
        req.expected_run_revision = 0;
        assert_eq!(store.tx_settle_live(req).unwrap_err().kind, KIND_REVISION_CONFLICT);
        assert_eq!(serde_json::to_value(store.state()).unwrap(), before);

        let mut req = request();
        req.acceptance_id = "missing".into();
        assert_eq!(
            store.tx_settle_live(req).unwrap_err().kind,
            crate::orchestration::run::KIND_ACCEPTANCE_NOT_RECORDED
        );
        assert_eq!(serde_json::to_value(store.state()).unwrap(), before);

        let mut req = request();
        req.binding_snapshot_digest = "binding-stale".into();
        assert_eq!(
            store.tx_settle_live(req).unwrap_err().kind,
            crate::orchestration::run::KIND_BINDING_MISMATCH
        );
        assert_eq!(serde_json::to_value(store.state()).unwrap(), before);

        let mut queue_store = accepted_store();
        queue_store.state_mut().nodes.get_mut("node-live-1").unwrap().queue_reservation =
            Some(QueueReservation { agent_uuid: "agent-live-1".into(), admission_id: "adm-1".into() });
        let queue_before = serde_json::to_value(queue_store.state()).unwrap();
        assert_eq!(
            queue_store.tx_settle_live(request()).unwrap_err().kind,
            crate::orchestration::run::KIND_QUEUE_CONFLICT
        );
        assert_eq!(serde_json::to_value(queue_store.state()).unwrap(), queue_before);

        let mut terminal_store = accepted_store();
        terminal_store.state_mut().runs.get_mut("run-live-1").unwrap().bound_pid = None;
        let terminal_before = serde_json::to_value(terminal_store.state()).unwrap();
        assert_eq!(
            terminal_store.tx_settle_live(request()).unwrap_err().kind,
            crate::orchestration::run::KIND_TERMINAL_NOT_LIVE
        );
        assert_eq!(serde_json::to_value(terminal_store.state()).unwrap(), terminal_before);

        let mut worktree_store = accepted_store();
        worktree_store.state_mut().worktrees.insert(
            "wt-1".into(),
            crate::orchestration::core_store::WorktreeRecord {
                worktree_uuid: "wt-1".into(),
                generation: 8,
                repo_id: "repo-1".into(),
                path: "/var/tmp/wt-1".into(),
                branch: "main".into(),
                created_ms: 1000,
                common_dir: "/var/tmp/repo/.git".into(),
                name: "wt-1".into(),
                machine_id: "m-1".into(),
                protected: false,
                remote_identity: None,
            },
        );
        let worktree_before = serde_json::to_value(worktree_store.state()).unwrap();
        assert_eq!(
            worktree_store.tx_settle_live(request()).unwrap_err().kind,
            crate::orchestration::run::KIND_BINDING_MISMATCH
        );
        assert_eq!(serde_json::to_value(worktree_store.state()).unwrap(), worktree_before);

        worktree_store.state_mut().worktrees.get_mut("wt-1").unwrap().generation = 7;
        assert!(worktree_store.tx_settle_live(request()).is_ok());
    }

    #[test]
    fn settle_live_duplicate_is_refused_without_advancing_revisions() {
        let mut store = accepted_store();
        store.tx_settle_live(request()).unwrap();
        let before = serde_json::to_value(store.state()).unwrap();
        assert_eq!(
            store.tx_settle_live(request()).unwrap_err().kind,
            crate::orchestration::run::KIND_ALREADY_SETTLED
        );
        assert_eq!(serde_json::to_value(store.state()).unwrap(), before);
    }

    #[test]
    fn put_run_increments_revision_once_per_change_and_keeps_acceptance_immutable() {
        let mut store = active_store();
        assert_eq!(store.run_by_uuid("run-live-1").unwrap().revision, 0);
        let mut run = store.run_by_uuid("run-live-1").unwrap().clone();
        run.updated_ms = 1001;
        let updated = store.put_run(run.clone()).unwrap();
        assert_eq!(updated.revision, 1);
        assert_eq!(store.put_run(updated.clone()).unwrap().revision, 1);

        let mut accepting = updated;
        let mut record = passed_acceptance(&accepting);
        record.phase = AcceptancePhase::Accepting;
        record.outcomes.clear();
        record.failure_code = None;
        record.head_before = None;
        record.head_after = None;
        record.clean_before = None;
        record.clean_after = None;
        record.finished_ms = None;
        accepting.acceptance_record = Some(record);
        let accepting = store.put_run(accepting).unwrap();
        assert_eq!(accepting.revision, 2);

        let mut rewrite = accepting.clone();
        let mut other = rewrite.acceptance_record.clone().unwrap();
        other.acceptance_id = "acceptance-2".into();
        rewrite.acceptance_record = Some(other);
        assert_eq!(
            store.put_run(rewrite).unwrap_err().kind,
            crate::orchestration::core_sm::KIND_INVALID_TRANSITION
        );

        let mut passed = accepting;
        let mut record = passed_acceptance(&passed);
        record.acceptance_id = "acceptance-1".into();
        passed.acceptance_record = Some(record);
        let passed = store.put_run(passed).unwrap();
        assert_eq!(passed.revision, 3);
        let mut rewrite = passed.clone();
        rewrite.acceptance_record.as_mut().unwrap().finished_ms = Some(201);
        assert_eq!(
            store.put_run(rewrite).unwrap_err().kind,
            crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
            "passed acceptance cannot be rewritten"
        );
    }

    #[test]
    fn load_rejects_inconsistent_settlement_with_recovery_required() {
        let mut store = accepted_store();
        store.tx_settle_live(request()).unwrap();
        let mut inconsistent = store.clone();
        inconsistent.state_mut().runs.get_mut("run-live-1").unwrap().settlement.as_mut().unwrap().after.run += 1;
        let dir = std::env::temp_dir().join(format!("hc-settle-load-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(CORE_STATE_FILE),
            serde_json::to_vec_pretty(&inconsistent.state()).unwrap(),
        )
        .unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn interrupt_accepting_runs_records_interrupted_once_and_persists() {
        let mut store = active_store();
        let mut run = store.run_by_uuid("run-live-1").unwrap().clone();
        let mut record = passed_acceptance(&run);
        record.phase = AcceptancePhase::Accepting;
        record.outcomes.clear();
        record.failure_code = None;
        record.head_before = None;
        record.head_after = None;
        record.clean_before = None;
        record.clean_after = None;
        record.finished_ms = None;
        run.acceptance_record = Some(record);
        let accepting = store.put_run(run).unwrap();
        assert_eq!(accepting.revision, 1);

        assert_eq!(store.interrupt_accepting_runs(5000).unwrap(), 1);
        let interrupted = store.run_by_uuid("run-live-1").unwrap();
        assert_eq!(interrupted.revision, 2);
        let record = interrupted.acceptance_record.as_ref().unwrap();
        assert_eq!(record.phase, AcceptancePhase::Interrupted);
        assert_eq!(record.failure_code.as_deref(), Some("interrupted"));
        assert_eq!(record.finished_ms, Some(5000));
        assert_eq!(store.interrupt_accepting_runs(6000).unwrap(), 0);

        let dir = std::env::temp_dir().join(format!("hc-settle-interrupt-{}", crate::platform::random_hex()));
        store.save_settlement(&dir).unwrap();
        let reloaded = CoreStore::load(&dir).unwrap();
        assert_eq!(
            reloaded.run_by_uuid("run-live-1").unwrap().acceptance_record.as_ref().unwrap().phase,
            AcceptancePhase::Interrupted
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn save_settlement_commits_a_valid_snapshot_and_refuses_invalid_state() {
        let mut store = accepted_store();
        store.tx_settle_live(request()).unwrap();
        let dir = std::env::temp_dir().join(format!("hc-settle-save-{}", crate::platform::random_hex()));
        store.save_settlement(&dir).unwrap();
        let reloaded = CoreStore::load(&dir).unwrap();
        assert_eq!(reloaded.run_by_uuid("run-live-1"), store.run_by_uuid("run-live-1"));

        let mut inconsistent = store.clone();
        inconsistent.state_mut().runs.get_mut("run-live-1").unwrap().settlement.as_mut().unwrap().after.run += 1;
        assert_eq!(inconsistent.save_settlement(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
