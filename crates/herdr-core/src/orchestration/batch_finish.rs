//! Deterministic command and runtime-Node finish settlement for batch dispatch:
//! observed exits, durable results, acceptance re-check and queue promotion.

use crate::orchestration::batch::{BatchExecutionTarget, BatchScopeKey};
use crate::orchestration::core_sm::{NodeEvent, NodeState, NodeTransitionContext};
use crate::orchestration::core_store::QueueRemovalTx;
use crate::orchestration::run::DeterministicResult;
use crate::runtime::State;
use crate::terminals::Terminal;
use std::sync::Arc;

pub const OUTPUT_SUMMARY_LIMIT: usize = 1024;
pub const CMD_STREAM_SUMMARY_LIMIT: usize = 4096;
pub const CMD_LOG_READ_WINDOW: usize = 64 * 1024;
pub const TRUNCATED_MARKER: &str = "[truncated]\n";
pub const CMD_TAIL_MAX_LINES: usize = 2;
pub const CMD_TAIL_MAX_COLS: usize = 120;

pub fn bounded_redacted_stream_tail(text: &str, limit: usize, secrets: &[&str]) -> (String, bool) {
    let mut redacted = crate::orchestration::handoff_portable::redact_credentials(text);
    let mut ordered: Vec<&str> = secrets.iter().copied().filter(|secret| !secret.is_empty()).collect();
    ordered.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    ordered.dedup();
    for secret in ordered {
        if !secret.is_empty() {
            redacted = redacted.replace(secret, "[redacted]");
        }
    }
    if redacted.len() <= limit {
        return (redacted, false);
    }
    let budget = limit.saturating_sub(TRUNCATED_MARKER.len());
    let mut start = redacted.len().saturating_sub(budget);
    while start < redacted.len() && !redacted.is_char_boundary(start) {
        start += 1;
    }
    (format!("{TRUNCATED_MARKER}{}", &redacted[start..]), true)
}

pub fn read_stream_tail(path: &std::path::Path, limit: usize, secrets: &[&str]) -> Option<(String, bool)> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let window = limit.max(CMD_LOG_READ_WINDOW) as u64;
    let file_truncated = len > window;
    let read_len = len.min(window);
    if read_len > 0 {
        file.seek(SeekFrom::End(-(read_len as i64))).ok()?;
    }
    let mut buf = Vec::with_capacity(read_len as usize);
    file.read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let (summary, text_truncated) = bounded_redacted_stream_tail(&text, limit, secrets);
    if !file_truncated && summary.is_empty() {
        return None;
    }
    let truncated = file_truncated || text_truncated;
    if file_truncated && !text_truncated {
        let budget = limit.saturating_sub(TRUNCATED_MARKER.len());
        let mut start = summary.len().saturating_sub(budget);
        while start < summary.len() && !summary.is_char_boundary(start) {
            start += 1;
        }
        return Some((format!("{TRUNCATED_MARKER}{}", &summary[start..]), true));
    }
    Some((summary, truncated))
}

pub fn capture_cmd_streams(
    existing: Option<&DeterministicResult>,
    secrets: &[&str],
) -> (Option<String>, Option<String>, Option<String>, Option<String>, Option<bool>, Option<bool>) {
    let stdout_path = existing.and_then(|r| r.stdout_path.clone());
    let stderr_path = existing.and_then(|r| r.stderr_path.clone());
    let stdout_obs = stdout_path
        .as_deref()
        .and_then(|p| read_stream_tail(std::path::Path::new(p), CMD_STREAM_SUMMARY_LIMIT, secrets));
    let stderr_obs = stderr_path
        .as_deref()
        .and_then(|p| read_stream_tail(std::path::Path::new(p), CMD_STREAM_SUMMARY_LIMIT, secrets));
    let (stdout_summary, stdout_truncated) = match stdout_obs {
        Some((s, t)) => (Some(s), Some(t)),
        None => (None, None),
    };
    let (stderr_summary, stderr_truncated) = match stderr_obs {
        Some((s, t)) => (Some(s), Some(t)),
        None => (None, None),
    };
    (stdout_path, stderr_path, stdout_summary, stderr_summary, stdout_truncated, stderr_truncated)
}

/// Produces the CMD child projection tail: credential-redacted, at most two
/// lines, and at most 120 total characters across those lines.
pub fn bounded_redacted_cmd_tail(text: &str) -> String {
    let redacted = crate::orchestration::handoff_portable::redact_credentials(text);
    let cleaned = bounded_redacted_summary(&redacted);
    let non_empty: Vec<&str> = cleaned.lines().filter(|line| !line.trim().is_empty()).collect();
    let keep = non_empty.len().saturating_sub(CMD_TAIL_MAX_LINES);
    let joined = non_empty[keep..].join("\n");
    if joined.chars().count() <= CMD_TAIL_MAX_COLS {
        return joined;
    }
    let mut kept: String = joined.chars().take(CMD_TAIL_MAX_COLS - 1).collect();
    kept.push('…');
    kept
}

pub fn bounded_redacted_summary(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut cleaned = String::new();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_' || bytes[index] == b'-' {
            let start = index;
            while index < bytes.len()
                && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'_' || bytes[index] == b'-')
            {
                index += 1;
            }
            let word = &text[start..index];
            if word.len() >= 24 {
                cleaned.push_str("[redacted]");
            } else {
                cleaned.push_str(word);
            }
        } else if let Some(ch) = text[index..].chars().next() {
            cleaned.push(ch);
            index += ch.len_utf8();
        } else {
            break;
        }
    }
    if cleaned.len() > OUTPUT_SUMMARY_LIMIT {
        let mut start = cleaned.len() - OUTPUT_SUMMARY_LIMIT;
        while !cleaned.is_char_boundary(start) {
            start += 1;
        }
        cleaned[start..].to_string()
    } else {
        cleaned
    }
}

pub fn bounded_redacted_summary_with_secrets(text: &str, secrets: &[&str]) -> String {
    let mut redacted = text.to_string();
    let mut ordered: Vec<&str> = secrets.iter().copied().filter(|secret| !secret.is_empty()).collect();
    ordered.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    ordered.dedup();
    for secret in ordered {
        redacted = redacted.replace(secret, "[redacted]");
    }
    bounded_redacted_summary(&redacted)
}

pub struct VerifyBatchNode {
    pub scope: BatchScopeKey,
    pub node_uuid: String,
    pub workspace_path: String,
}

#[derive(Default)]
pub struct BatchFinishActions {
    pub verify: Vec<VerifyBatchNode>,
    pub promote: Vec<(BatchScopeKey, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchVerifyDecision {
    Pass { actor: String },
    Fail { reason: String },
    KeepVerifying { reason: String },
}

pub fn evaluate_deterministic_command_evidence(
    node: &crate::orchestration::core_sm::NodeRow,
    result: Option<&DeterministicResult>,
) -> Result<(), &'static str> {
    if node.deterministic_receipt.as_deref().is_none_or(|s| s.trim().is_empty()) {
        return Err("missing_deterministic_receipt");
    }
    let Some(result) = result else {
        return Err("missing_deterministic_result");
    };
    if !result.ended
        || result.outcome != "succeeded"
        || result.exit_code != Some(0)
        || result.failure_reason.is_some()
    {
        return Err("deterministic_contract_unsatisfied");
    }
    Ok(())
}

pub fn decide_batch_verification(
    is_command: bool,
    has_acceptance_commands: bool,
    outcomes_result: Result<&[crate::orchestration::run::verdict::AcceptanceOutcome], &str>,
    deterministic_evidence: Result<(), &'static str>,
    core_id: &str,
) -> BatchVerifyDecision {
    let machine_actor = format!("core:batch_verifier:{core_id}");
    if !is_command {
        if !has_acceptance_commands {
            return BatchVerifyDecision::KeepVerifying {
                reason: "evidence_not_recorded: no acceptance commands declared for this task attempt".to_string(),
            };
        }
        return match outcomes_result {
            Ok(outcomes) if crate::orchestration::run::verdict::acceptance_passed(outcomes) => {
                BatchVerifyDecision::Pass { actor: machine_actor }
            }
            Ok(outcomes) if outcomes.is_empty() => BatchVerifyDecision::KeepVerifying {
                reason: "evidence_not_recorded: no acceptance commands were run for this attempt".to_string(),
            },
            Ok(_) => BatchVerifyDecision::Fail { reason: "acceptance_failed".to_string() },
            Err(error) => BatchVerifyDecision::Fail { reason: format!("acceptance_failed: {error}") },
        };
    }
    match deterministic_evidence {
        Err(reason @ ("missing_deterministic_receipt" | "missing_deterministic_result")) => {
            return BatchVerifyDecision::KeepVerifying { reason: reason.to_string() };
        }
        Err(reason) => {
            return BatchVerifyDecision::Fail { reason: reason.to_string() };
        }
        Ok(()) => {}
    }
    if !has_acceptance_commands {
        return BatchVerifyDecision::Pass { actor: machine_actor };
    }
    match outcomes_result {
        Ok(outcomes) if crate::orchestration::run::verdict::acceptance_passed(outcomes) => {
            BatchVerifyDecision::Pass { actor: machine_actor }
        }
        Ok(outcomes) if outcomes.is_empty() => BatchVerifyDecision::KeepVerifying {
            reason: "evidence_not_recorded: no acceptance commands were run for this command".to_string(),
        },
        Ok(_) => BatchVerifyDecision::Fail { reason: "acceptance_failed".to_string() },
        Err(error) => BatchVerifyDecision::Fail { reason: format!("acceptance_failed: {error}") },
    }
}

pub fn observe_terminal_finish(
    st: &mut State,
    terminal: &Terminal,
    output: Option<String>,
    now_ms: u64,
) -> BatchFinishActions {
    observe_terminal_finish_with_secrets(st, terminal, output, now_ms, &[])
}

pub fn observe_terminal_finish_with_secrets(
    st: &mut State,
    terminal: &Terminal,
    output: Option<String>,
    now_ms: u64,
    secrets: &[&str],
) -> BatchFinishActions {
    let mut actions = BatchFinishActions::default();
    let located = st.orchestration.core.state().batches.records.values().find_map(|record| {
        record
            .items
            .iter()
            .find(|item| item.reserved_terminal_id.as_deref() == Some(terminal.address.as_str()))
            .map(|item| (record.scope.clone(), item.clone()))
    });
    let Some((scope, item)) = located else { return actions };
    let Some(node_uuid) = item.node_uuid.clone() else { return actions };
    let node = st.orchestration.core.state().nodes.get(&node_uuid).cloned();
    let Some(node) = node else { return actions };
    if node.state.is_terminal()
        || st.orchestration.core.deterministic_result(&node_uuid).is_some_and(|result| result.ended)
    {
        return actions;
    }
    let is_cmd = matches!(item.target, BatchExecutionTarget::Cmd { .. });
    let reason = terminal.reason.clone().unwrap_or_default();
    let duration_ms = terminal
        .finished_ms
        .unwrap_or(now_ms)
        .saturating_sub(terminal.program_started_ms.unwrap_or(terminal.created_ms));
    let output_summary = output
        .map(|text| bounded_redacted_summary_with_secrets(&text, secrets))
        .filter(|text| !text.trim().is_empty());
    if is_cmd {
        let existing = st.orchestration.core.deterministic_result(&node_uuid).cloned();
        let (stdout_path, stderr_path, stdout_summary, stderr_summary, stdout_truncated, stderr_truncated) =
            capture_cmd_streams(existing.as_ref(), secrets);
        let output_summary = output_summary
            .or_else(|| {
                stdout_summary
                    .clone()
                    .map(|s| bounded_redacted_summary_with_secrets(&s, secrets))
                    .filter(|s| !s.trim().is_empty())
            })
            .or_else(|| {
                stderr_summary
                    .clone()
                    .map(|s| bounded_redacted_summary_with_secrets(&s, secrets))
                    .filter(|s| !s.trim().is_empty())
            });
        let (result_outcome, termination_reason, failure_reason) = if reason == "killed" {
            ("cancelled", "canceled", Some("cancelled".to_string()))
        } else if reason == "exited" && terminal.exit_code == Some(0) {
            ("succeeded", "succeeded", None)
        } else if reason == "exited" && terminal.exit_code.is_some() {
            ("failed", "failed", Some("nonzero_exit".to_string()))
        } else if reason == "exited" && let Some(signal) = terminal.signal {
            ("failed", "failed", Some(format!("signal_{signal}")))
        } else {
            ("failed", "failed", Some("terminal_lost".to_string()))
        };
        st.orchestration.core.set_deterministic_result(
            &node_uuid,
            DeterministicResult {
                ended: true,
                outcome: result_outcome.to_string(),
                termination_reason: Some(termination_reason.to_string()),
                exit_code: terminal.exit_code,
                duration_ms: Some(duration_ms),
                output_summary,
                failure_reason,
                stdout_path,
                stderr_path,
                stdout_summary,
                stderr_summary,
                stdout_truncated,
                stderr_truncated,
                cwd: existing.as_ref().and_then(|r| r.cwd.clone()),
                env_keys: existing.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
            },
        );
        // When a command exits naturally while paused/waiting, record exit evidence
        // only and leave the wait intact; resume_paused_node consumes it once.
        if node.state == NodeState::Waiting && result_outcome != "cancelled" {
            let _ = st.orchestration.save_core_state();
            return actions;
        }
        // A fast command can finish naturally before tx_batch_launch_finish activates
        // the Ready node; activate first so DeterministicCompleted/Fail stay on the
        // state machine and record attempt=1.
        let ready_activation = if node.state == NodeState::Ready && result_outcome != "cancelled" {
            st.orchestration.core.tx_node_event(
                &node_uuid,
                NodeEvent::Activate,
                &NodeTransitionContext {
                    queue_head_matches: true,
                    queue_entry_token_matches: true,
                    agent_ready_or_idle: true,
                    queue_membership_count: 1,
                    ..Default::default()
                },
            )
        } else {
            Ok(node.clone())
        };
        let applied = ready_activation.and_then(|_| match result_outcome {
            "succeeded" => {
                let receipt = format!("exit_code=0 duration_ms={duration_ms}");
                st.orchestration.core.tx_node_event(
                    &node_uuid,
                    NodeEvent::DeterministicCompleted,
                    &NodeTransitionContext { deterministic_receipt: Some(receipt), ..Default::default() },
                )
            }
            "cancelled" => {
                st.orchestration.core.tx_node_event(&node_uuid, NodeEvent::Cancel, &NodeTransitionContext::default())
            }
            _ => st.orchestration.core.tx_node_event(&node_uuid, NodeEvent::Fail, &NodeTransitionContext::default()),
        });
        let transitioned_verifying = match &applied {
            Ok(next) => next.state == NodeState::Verifying,
            Err(error) => {
                eprintln!(
                    "core: command finish transition refused for node {node_uuid} (state={}): {}",
                    node.state.name(),
                    error.message
                );
                false
            }
        };
        let workspace_path = item.effective.cwd.clone().or_else(|| {
            item.worktree_uuid
                .as_deref()
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
                .map(|workspace| workspace.path.clone())
        });
        if result_outcome == "succeeded"
            && transitioned_verifying
            && let Some(workspace_path) = workspace_path
        {
            actions.verify.push(VerifyBatchNode { scope: scope.clone(), node_uuid: node_uuid.clone(), workspace_path });
        }
        let _ = st.orchestration.save_core_state();
        return actions;
    }
    if node.node_kind == crate::orchestration::core_sm::NodeKind::Prompt {
        let _ = st.orchestration.save_core_state();
        return actions;
    }
    let observed_exit = terminal.state == "finished" && terminal.exit_code == Some(0) && terminal.signal.is_none();
    let is_verifier_assignment = node.node_kind == crate::orchestration::core_sm::NodeKind::Verify
        || st.orchestration.core.state().runs.values().any(|run| {
            run.node_uuid == node_uuid && st.orchestration.core.is_verifier_assignment_run(&run.run_id, &run.node_uuid)
        });
    let has_run_acceptance = st
        .orchestration
        .core
        .state()
        .runs
        .values()
        .filter(|run| run.node_uuid == node_uuid && run.attempt == node.attempt)
        .max_by_key(|run| run.attempt)
        .is_some_and(|run| !run.acceptance.is_empty());
    if node.state == NodeState::Active && reason != "killed" {
        let applied = if observed_exit {
            st.orchestration.core.tx_node_event(
                &node_uuid,
                NodeEvent::NormalTurnEnd,
                &NodeTransitionContext::default(),
            )
        } else {
            st.orchestration.core.tx_node_event(&node_uuid, NodeEvent::Fail, &NodeTransitionContext::default())
        };
        let transitioned_verifying = match &applied {
            Ok(next) => next.state == NodeState::Verifying,
            Err(error) => {
                eprintln!(
                    "core: node finish transition refused for node {node_uuid} (state={}): {}",
                    node.state.name(),
                    error.message
                );
                false
            }
        };
        if observed_exit
            && transitioned_verifying
            && !is_verifier_assignment
            && has_run_acceptance
            && let Some(workspace_path) = item
                .worktree_uuid
                .as_deref()
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
                .map(|workspace| workspace.path.clone())
        {
            actions.verify.push(VerifyBatchNode { scope: scope.clone(), node_uuid: node_uuid.clone(), workspace_path });
        }
    }
    let node_terminal =
        st.orchestration.core.state().nodes.get(&node_uuid).is_some_and(|node| node.state.is_terminal());
    if node_terminal {
        release_queue_head(st, &scope, item.agent_uuid.as_deref(), &node_uuid, &mut actions);
    }
    let _ = st.orchestration.save_core_state();
    actions
}

pub fn release_queue_head(
    st: &mut State,
    scope: &BatchScopeKey,
    agent_uuid: Option<&str>,
    node_uuid: &str,
    actions: &mut BatchFinishActions,
) {
    let Some(agent_uuid) = agent_uuid else { return };
    let Some(agent) = st.orchestration.core.state().agents.get(agent_uuid).cloned() else { return };
    let Some(head) = agent.node_queue.first().cloned() else { return };
    if head.node_uuid != node_uuid {
        return;
    }
    let node_revision = st.orchestration.core.state().nodes.get(node_uuid).map(|node| node.revision).unwrap_or(0);
    let _ = st.orchestration.core.tx_queue_removal_or_head_ended(QueueRemovalTx {
        node_uuid: node_uuid.to_string(),
        expected_node_revision: node_revision,
        agent_uuid: agent_uuid.to_string(),
        expected_agent_revision: agent.revision,
        admission_id: head.admission_id.clone(),
        expected_attempt: head.expected_attempt,
        head_ended: true,
    });
    let terminal_live = st
        .orchestration
        .core
        .state()
        .agents
        .get(agent_uuid)
        .and_then(|agent| agent.terminal_address.as_deref())
        .and_then(crate::terminals::parse_id)
        .and_then(|id| st.reg.terminals.get(&id))
        .is_some_and(|terminal| terminal.is_live());
    if !terminal_live
        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(agent_uuid)
        && agent.terminal_address.take().is_some()
    {
        agent.revision = agent.revision.saturating_add(1);
    }
    if st.orchestration.core.state().agents.get(agent_uuid).is_some_and(|agent| !agent.node_queue.is_empty()) {
        actions.promote.push((scope.clone(), agent_uuid.to_string()));
    }
}

pub async fn verify_node(core: Arc<crate::runtime::Core>, job: VerifyBatchNode) {
    let (run_uuid, bound_attempt, acceptance) = {
        let st = core.lock();
        let state = st.orchestration.core.state();
        let Some(node) = state.nodes.get(&job.node_uuid) else {
            eprintln!("core: cannot verify node {}: node is missing", job.node_uuid);
            return;
        };
        if node.state != NodeState::Verifying {
            eprintln!(
                "core: cannot verify node {}: node is {} rather than verifying",
                job.node_uuid,
                node.state.name()
            );
            return;
        }
        if node.node_kind == crate::orchestration::core_sm::NodeKind::Verify
            || state
                .runs
                .values()
                .any(|run| run.node_uuid == job.node_uuid && st.orchestration.core.is_verifier_assignment_run(&run.run_id, &run.node_uuid))
        {
            eprintln!(
                "core: cannot verify node {}: verifier assignments use the trusted submit service",
                job.node_uuid
            );
            return;
        }
        let run = state
            .runs
            .values()
            .filter(|run| run.node_uuid == job.node_uuid && run.attempt == node.attempt)
            .max_by_key(|run| run.attempt)
            .cloned();
        let acceptance = match &run {
            Some(run) => run.acceptance.clone(),
            None => {
                let item = state
                    .batches
                    .records
                    .values()
                    .flat_map(|record| record.items.iter())
                    .find(|item| item.node_uuid.as_deref() == Some(job.node_uuid.as_str()));
                let Some(item) = item else {
                    eprintln!("core: cannot verify node {} attempt {}: no batch item", job.node_uuid, node.attempt);
                    return;
                };
                if !matches!(item.target, BatchExecutionTarget::Cmd { .. }) {
                    eprintln!(
                        "core: cannot verify node {} attempt {}: no bound run record",
                        job.node_uuid, node.attempt
                    );
                    return;
                }
                item.effective.accept.clone().map(|command| vec![command]).unwrap_or_default()
            }
        };
        (run.map(|run| run.run_id), node.attempt, acceptance)
    };
    let commands: Vec<crate::orchestration::report::DeclaredCommand> = acceptance
        .iter()
        .map(|command| crate::orchestration::report::DeclaredCommand { command: command.clone() })
        .collect();
    // Tasks without declared acceptance commands stay in Verifying until explicit verification runs.
    if run_uuid.is_some() && commands.is_empty() {
        eprintln!(
            "core: keeping node {} in verifying: no acceptance commands declared for this task attempt",
            job.node_uuid
        );
        return;
    }
    let outcomes_result = if commands.is_empty() {
        Ok(Vec::new())
    } else {
        crate::orchestration::report::run_all(&core, &commands, &job.workspace_path, None).await
    };
    let outcomes_for_decision = match &outcomes_result {
        Ok(outcomes) => Ok(outcomes.as_slice()),
        Err(error) => Err(error.message.as_str()),
    };
    let is_command = run_uuid.is_none();
    {
        let mut st = core.lock();
        let now = crate::runtime::now_ms();
        let scope = &job.scope;
        let Some(node) = st.orchestration.core.state().nodes.get(&job.node_uuid).cloned() else {
            return;
        };
        if node.attempt != bound_attempt || node.state != NodeState::Verifying {
            eprintln!(
                "core: cannot finish verification for {}: node {} moved to {} attempt {}",
                run_uuid.as_deref().unwrap_or(&job.node_uuid),
                job.node_uuid,
                node.state.name(),
                node.attempt
            );
            return;
        }
        let deterministic_evidence = if is_command {
            evaluate_deterministic_command_evidence(&node, st.orchestration.core.deterministic_result(&job.node_uuid))
        } else {
            Ok(())
        };
        let decision = decide_batch_verification(
            is_command,
            !commands.is_empty(),
            outcomes_for_decision,
            deterministic_evidence,
            &core.info.id,
        );
        let (success, failure_reason, verified_actor) = match decision {
            BatchVerifyDecision::Pass { actor } => (true, None, Some(actor)),
            BatchVerifyDecision::Fail { reason } => (false, Some(reason), None),
            BatchVerifyDecision::KeepVerifying { reason } => {
                eprintln!("core: keeping node {} in verifying: {reason}", job.node_uuid);
                return;
            }
        };
        let outcomes = outcomes_result.unwrap_or_default();
        let item = st.orchestration.core.state().batches.get(scope).ok().cloned().and_then(|record| {
            record.items.iter().find(|item| item.node_uuid.as_deref() == Some(job.node_uuid.as_str())).cloned()
        });
        if let Some(run_uuid) = run_uuid.as_deref() {
            let Some(mut run) = st.orchestration.core.state().runs.get(run_uuid).cloned() else {
                return;
            };
            if run.node_uuid != job.node_uuid || run.attempt != bound_attempt || run.acceptance != acceptance {
                eprintln!("core: cannot finish verification for {run_uuid}: bound run changed");
                return;
            }
            let commit =
                crate::orchestration::git::verify_commit_blocking(std::path::Path::new(&job.workspace_path), "HEAD")
                    .unwrap_or_default();
            crate::orchestration::report::record_acceptance(&mut run, &commit, &outcomes, now);
            run.verify = Some(crate::orchestration::run::VerifyRecord {
                commit: commit.clone(),
                summary: failure_reason.clone().unwrap_or_default(),
                entered_ms: Some(now),
                notified_ms: None,
            });
            run.history.push(crate::orchestration::run::Edge {
                event: if success { NodeEvent::VerificationPassed } else { NodeEvent::Fail },
                from: Some(NodeState::Verifying),
                to: if success { NodeState::Completed } else { NodeState::Failed },
                skip: false,
                ms: now,
                note: failure_reason.clone().unwrap_or_default(),
                basis: String::new(),
            });
            run.updated_ms = now;
            if let Err(error) = st.orchestration.core.put_run(run) {
                eprintln!("core: cannot record verification for {run_uuid}: {}", error.message);
                return;
            }
        } else {
            let item_acceptance = item
                .as_ref()
                .and_then(|item| item.effective.accept.clone())
                .map(|command| vec![command])
                .unwrap_or_default();
            if !item.as_ref().is_some_and(|item| matches!(item.target, BatchExecutionTarget::Cmd { .. }))
                || item_acceptance != acceptance
            {
                eprintln!("core: cannot finish verification for node {}: command acceptance changed", job.node_uuid);
                return;
            }
        }
        let event = if success { NodeEvent::VerificationPassed } else { NodeEvent::Fail };
        let ctx = if let Some(actor) = verified_actor {
            NodeTransitionContext { actor_agent_uuid: Some(actor), ..Default::default() }
        } else {
            NodeTransitionContext::default()
        };
        if let Err(error) = st.orchestration.core.tx_node_event(&job.node_uuid, event, &ctx) {
            eprintln!("core: cannot transition node {}: {}", job.node_uuid, error.message);
            return;
        }
        if !success && let Some(mut result) = st.orchestration.core.deterministic_result(&job.node_uuid).cloned() {
            result.outcome = "failed".into();
            result.failure_reason = failure_reason;
            st.orchestration.core.set_deterministic_result(&job.node_uuid, result);
        }
        let mut actions = BatchFinishActions::default();
        if let Some(item) = item.as_ref() {
            release_queue_head(&mut st, scope, item.agent_uuid.as_deref(), &job.node_uuid, &mut actions);
        }
        let _ = st.orchestration.save_core_state();
        for (scope, agent_uuid) in actions.promote {
            let _ = core.jobs.send(crate::notes::Job::PromoteQueuedBatchNode { scope, agent_uuid });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cmd_tail_keeps_at_most_two_lines_120_cols_and_redacts_secrets() {
        let raw = "line-0\nline-1 api_key=sk-1234567890abcdefghijkl\nline-2 ".to_string() + &"z".repeat(150);
        let tail = bounded_redacted_cmd_tail(&raw);
        assert!(tail.lines().count() <= CMD_TAIL_MAX_LINES, "{tail}");
        assert!(tail.chars().count() <= CMD_TAIL_MAX_COLS, "{tail}");
        assert!(!tail.contains("sk-1234567890abcdefghijkl"), "secret leaked: {tail}");
        assert!(tail.contains("[REDACTED") || tail.contains("[redacted]"), "{tail}");
    }

    #[test]
    fn stream_tail_redacts_longest_secret_first_and_truncates_on_utf8_boundary() {
        let text = format!("{}prefix secret-val-long secret-val", "é".repeat(40));
        let (summary, truncated) = bounded_redacted_stream_tail(&text, 48, &["secret-val", "secret-val-long"]);
        assert!(truncated, "{summary}");
        assert!(summary.starts_with(TRUNCATED_MARKER), "{summary}");
        assert!(summary.len() <= 48, "len={}", summary.len());
        assert!(!summary.contains("secret-val"), "secret leaked: {summary}");
        assert!(summary.contains("[redacted]"), "{summary}");

        let dir = crate::test_tmp().join(format!("hc-stream-tail-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        let empty = dir.join("empty.log");
        std::fs::write(&empty, b"").unwrap();
        assert_eq!(read_stream_tail(&empty, 64, &[]), None);

        let large = dir.join("large.log");
        let payload = format!("{}\nEND secret-token-value\n", "a".repeat(CMD_LOG_READ_WINDOW + 128));
        std::fs::write(&large, payload.as_bytes()).unwrap();
        let (file_summary, file_truncated) =
            read_stream_tail(&large, 64, &["secret-token-value"]).expect("non-empty tail");
        assert!(file_truncated, "{file_summary}");
        assert!(file_summary.starts_with(TRUNCATED_MARKER), "{file_summary}");
        assert!(!file_summary.contains("secret-token-value"), "secret leaked: {file_summary}");
        assert!(file_summary.contains("END [redacted]"), "{file_summary}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn test_core(tag: &str) -> (Arc<crate::runtime::Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-bf-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let paths = crate::paths::Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().unwrap();
        let core = crate::runtime::Core::start(paths, crate::api::CoreInfo { id: "m1".into(), name: "m1".into() })
            .unwrap();
        (core, root)
    }

    #[test]
    fn cmd_exit_while_paused_records_evidence_preserves_wait_and_consumes_once_on_resume() {
        use crate::orchestration::batch::{
            BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchItemState,
        };
        use crate::orchestration::core_sm::{NodeKind, NodeRow};
        use crate::orchestration::core_store::{ConfirmationStatus, ScopeConfirmation};
        use crate::orchestration::types::{WaitOwner, WaitReason};
        use std::collections::{BTreeMap, BTreeSet};

        let (core, root) = test_core("paused-cmd");
        let scope = BatchScopeKey::new("m1", "default", "req-paused-cmd");
        let term_id = {
            let mut st = core.lock();
            let term_id = st
                .reg
                .create(
                    crate::terminals::NewTerminal {
                        argv: vec!["true".into()],
                        cwd: root.display().to_string(),
                        identity: "test".into(),
                        ..Default::default()
                    },
                    1000,
                )
                .unwrap();
            let addr = crate::terminals::address(term_id);
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: "n-cmd-paused".into(),
                    handle: "node-cmd-paused".into(),
                    node_kind: NodeKind::Command,
                    title: "true".into(),
                    summary: "true".into(),
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: BTreeSet::new(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .unwrap();
            st.orchestration
                .core
                .state_mut()
                .batches
                .commit(&BatchCommitInput {
                    batch_id: "batch-paused-cmd".into(),
                    scope: scope.clone(),
                    repo_id: "repo".into(),
                    changes: Vec::new(),
                    defaults: BatchDefaults::default(),
                    items: vec![BatchCommitItem {
                        task: None,
                        overrides: BatchItemOverride { cwd: Some(root.display().to_string()), ..Default::default() },
                        claim: None,
                        target: BatchExecutionTarget::Cmd { shell: "true".into() },
                        node_uuid: Some("n-cmd-paused".into()),
                        agent_uuid: None,
                        worktree_uuid: None,
                        attempt: Some(0),
                    }],
                    source_sha256: BTreeMap::new(),
                    scope_digest: None,
                    now_ms: 1000,
                })
                .unwrap();
            st.orchestration.core.tx_batch_launch_intent(&scope, "n-cmd-paused", None, 0, &addr, 1001).unwrap();
            st.orchestration
                .core
                .tx_batch_launch_finish(&scope, "n-cmd-paused", BatchItemState::Started, Some(1), None, 1002)
                .unwrap();
            st.orchestration
                .core
                .apply_human_pause("n-cmd-paused", &WaitOwner::Human("owner".into()), "hold", 1005)
                .unwrap();
            term_id
        };

        let mut st = core.lock();
        let before = st.orchestration.core.state().nodes["n-cmd-paused"].clone();
        assert_eq!(before.state, NodeState::Waiting);
        assert_eq!(before.wait.as_ref().map(|w| w.wait_cause), Some(WaitReason::PausedByHuman));

        st.reg.finish(term_id, Some(0), None, "exited", 1010);
        let terminal = st.reg.terminals[&term_id].clone();
        let actions = observe_terminal_finish_with_secrets(&mut st, &terminal, None, 1010, &[]);
        assert!(actions.verify.is_empty(), "paused command exit must not enqueue verify immediately");
        let after_exit = st.orchestration.core.state().nodes["n-cmd-paused"].clone();
        assert_eq!(after_exit.state, NodeState::Waiting);
        assert_eq!(after_exit.wait, before.wait);
        assert_eq!(after_exit.revision, before.revision);
        assert!(after_exit.deterministic_receipt.is_none());
        let recorded = st.orchestration.core.deterministic_result("n-cmd-paused").expect("exit evidence recorded");
        assert!(recorded.ended);
        assert_eq!(recorded.outcome, "succeeded");
        assert_eq!(recorded.exit_code, Some(0));

        // Duplicate late exit does not alter wait state or revision.
        let dup_actions = observe_terminal_finish_with_secrets(&mut st, &terminal, None, 1020, &[]);
        assert!(dup_actions.verify.is_empty());
        assert_eq!(st.orchestration.core.state().nodes["n-cmd-paused"], after_exit);

        st.orchestration
            .core
            .record_scope_confirmation(ScopeConfirmation {
                token: "confirm-paused-cmd".into(),
                node_uuid: "n-cmd-paused".into(),
                scope_version: "v1".into(),
                confirmer: WaitOwner::Human("owner".into()),
                confirmed_ms: 1030,
                expires_at_ms: 2000,
                status: ConfirmationStatus::Active,
                expired_ms: None,
                consumed_ms: None,
            })
            .unwrap();
        let resumed = st
            .orchestration
            .core
            .resume_paused_node(
                "n-cmd-paused",
                Some("confirm-paused-cmd"),
                &crate::orchestration::authority::AuthorityStore::new(),
                1040,
            )
            .unwrap();
        assert_eq!(resumed.state, NodeState::Verifying);
        assert!(resumed.wait.is_none());
        assert_eq!(resumed.deterministic_receipt.as_deref(), Some("exit_code=0 duration_ms=10"));

        // Consuming again is a no-op so the deferred exit is applied strictly once.
        let rev = resumed.revision;
        assert!(st.orchestration.core.consume_deferred_deterministic_exit("n-cmd-paused", 1050).unwrap().is_none());
        assert_eq!(st.orchestration.core.state().nodes["n-cmd-paused"].revision, rev);

        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cmd_cancel_first_ignores_late_success_exit() {
        use crate::orchestration::batch::{
            BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchItemState,
        };
        use crate::orchestration::core_sm::{NodeKind, NodeRow};
        use crate::orchestration::types::WaitOwner;
        use std::collections::{BTreeMap, BTreeSet};

        let (core, root) = test_core("cancel-first");
        let scope = BatchScopeKey::new("m1", "default", "req-cancel-first");
        let term_id = {
            let mut st = core.lock();
            let term_id = st
                .reg
                .create(
                    crate::terminals::NewTerminal {
                        argv: vec!["sleep".into(), "5".into()],
                        cwd: root.display().to_string(),
                        identity: "test".into(),
                        ..Default::default()
                    },
                    1000,
                )
                .unwrap();
            let addr = crate::terminals::address(term_id);
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: "n-cmd-cancel".into(),
                    handle: "node-cmd-cancel".into(),
                    node_kind: NodeKind::Command,
                    title: "sleep 5".into(),
                    summary: "sleep 5".into(),
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: BTreeSet::new(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .unwrap();
            st.orchestration
                .core
                .state_mut()
                .batches
                .commit(&BatchCommitInput {
                    batch_id: "batch-cancel-first".into(),
                    scope: scope.clone(),
                    repo_id: "repo".into(),
                    changes: Vec::new(),
                    defaults: BatchDefaults::default(),
                    items: vec![BatchCommitItem {
                        task: None,
                        overrides: BatchItemOverride { cwd: Some(root.display().to_string()), ..Default::default() },
                        claim: None,
                        target: BatchExecutionTarget::Cmd { shell: "sleep 5".into() },
                        node_uuid: Some("n-cmd-cancel".into()),
                        agent_uuid: None,
                        worktree_uuid: None,
                        attempt: Some(0),
                    }],
                    source_sha256: BTreeMap::new(),
                    scope_digest: None,
                    now_ms: 1000,
                })
                .unwrap();
            st.orchestration.core.tx_batch_launch_intent(&scope, "n-cmd-cancel", None, 0, &addr, 1001).unwrap();
            st.orchestration
                .core
                .tx_batch_launch_finish(&scope, "n-cmd-cancel", BatchItemState::Started, Some(1), None, 1002)
                .unwrap();
            st.orchestration
                .core
                .apply_human_pause("n-cmd-cancel", &WaitOwner::Human("owner".into()), "hold", 1005)
                .unwrap();
            term_id
        };

        let mut st = core.lock();
        st.reg.finish(term_id, None, None, "killed", 1010);
        let killed = st.reg.terminals[&term_id].clone();
        observe_terminal_finish_with_secrets(&mut st, &killed, None, 1010, &[]);
        let cancelled = st.orchestration.core.state().nodes["n-cmd-cancel"].clone();
        assert_eq!(cancelled.state, NodeState::Cancelled);
        assert!(cancelled.wait.is_none());

        let mut late = killed;
        late.exit_code = Some(0);
        late.reason = Some("exited".into());
        let late_actions = observe_terminal_finish_with_secrets(&mut st, &late, None, 1020, &[]);
        assert!(late_actions.verify.is_empty());
        assert_eq!(st.orchestration.core.state().nodes["n-cmd-cancel"], cancelled);
        assert_eq!(
            st.orchestration.core.deterministic_result("n-cmd-cancel").map(|r| r.outcome.as_str()),
            Some("cancelled")
        );

        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn verify_decision_enforces_non_empty_evidence_and_deterministic_contract() {
        use crate::orchestration::run::verdict::AcceptanceOutcome;

        assert_eq!(
            decide_batch_verification(false, false, Ok(&[]), Ok(()), "m1"),
            BatchVerifyDecision::KeepVerifying {
                reason: "evidence_not_recorded: no acceptance commands declared for this task attempt".to_string()
            }
        );
        assert_eq!(
            decide_batch_verification(false, true, Ok(&[]), Ok(()), "m1"),
            BatchVerifyDecision::KeepVerifying {
                reason: "evidence_not_recorded: no acceptance commands were run for this attempt".to_string()
            }
        );
        assert_eq!(
            decide_batch_verification(
                false,
                true,
                Ok(&[AcceptanceOutcome { command: "true".into(), exit_code: 0 }]),
                Ok(()),
                "m1"
            ),
            BatchVerifyDecision::Pass { actor: "core:batch_verifier:m1".to_string() }
        );
        assert_eq!(
            decide_batch_verification(
                false,
                true,
                Ok(&[AcceptanceOutcome { command: "false".into(), exit_code: 1 }]),
                Ok(()),
                "m1"
            ),
            BatchVerifyDecision::Fail { reason: "acceptance_failed".to_string() }
        );
        assert_eq!(
            decide_batch_verification(true, false, Ok(&[]), Err("missing_deterministic_receipt"), "m1"),
            BatchVerifyDecision::KeepVerifying { reason: "missing_deterministic_receipt".to_string() }
        );
        assert_eq!(
            decide_batch_verification(true, false, Ok(&[]), Err("missing_deterministic_result"), "m1"),
            BatchVerifyDecision::KeepVerifying { reason: "missing_deterministic_result".to_string() }
        );
        assert_eq!(
            decide_batch_verification(true, false, Ok(&[]), Err("deterministic_contract_unsatisfied"), "m1"),
            BatchVerifyDecision::Fail { reason: "deterministic_contract_unsatisfied".to_string() }
        );
        assert_eq!(
            decide_batch_verification(true, false, Ok(&[]), Ok(()), "m1"),
            BatchVerifyDecision::Pass { actor: "core:batch_verifier:m1".to_string() }
        );
        assert_eq!(
            decide_batch_verification(
                true,
                true,
                Ok(&[AcceptanceOutcome { command: "false".into(), exit_code: 1 }]),
                Ok(()),
                "m1"
            ),
            BatchVerifyDecision::Fail { reason: "acceptance_failed".to_string() }
        );
    }

    #[test]
    fn task_without_acceptance_and_verifier_assignment_never_enqueue_batch_verify() {
        use crate::orchestration::batch::{BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride};
        use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeKind};
        use crate::orchestration::sandbox::EnforcementState;
        use crate::orchestration::types::WorkspaceRecord;
        use std::collections::BTreeMap;

        let (core, root) = test_core("no-auto-verify");
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert(
            "w1".into(),
            WorkspaceRecord {
                workspace_id: "w1".into(),
                repo_id: "repo".into(),
                path: root.display().to_string(),
                branch: "main".into(),
                created_ms: 1000,
                common_dir: root.join(".git").display().to_string(),
                name: "w1".into(),
                generation: 1,
            },
        );
        for (req, node_id, agent_id, run_id, kind) in [
            ("req-task", "n-task", "a-task", "r-task", NodeKind::Task),
            ("req-verify", "n-verify", "a-verify", "r-verify", NodeKind::Verify),
        ] {
            let term_id = st
                .reg
                .create(
                    crate::terminals::NewTerminal {
                        argv: vec!["true".into()],
                        cwd: root.display().to_string(),
                        identity: "test".into(),
                        ..Default::default()
                    },
                    1000,
                )
                .unwrap();
            let addr = crate::terminals::address(term_id);
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: agent_id.into(),
                    handle: agent_id.into(),
                    display_name: agent_id.into(),
                    revision: 0,
                    state: AgentState::Active,
                    parent_agent_uuid: None,
                    worktree_uuid: Some("w1".into()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: Some(addr.clone()),
                    session: None,
                })
                .unwrap();
            let mut run = crate::orchestration::run::sample_record(NodeState::Active);
            run.run_id = run_id.into();
            run.node_uuid = node_id.into();
            run.agent_uuid = agent_id.into();
            run.attempt = 1;
            run.terminal = Some(addr.clone());
            run.workspace_id = Some("w1".into());
            run.acceptance = if kind == NodeKind::Verify { vec!["true".into()] } else { Vec::new() };
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
            st.orchestration.core.state_mut().nodes.get_mut(node_id).unwrap().node_kind = kind;

            let scope = BatchScopeKey::new("m1", "default", req);
            st.orchestration
                .core
                .state_mut()
                .batches
                .commit(&BatchCommitInput {
                    batch_id: format!("batch-{req}"),
                    scope: scope.clone(),
                    repo_id: "repo".into(),
                    changes: Vec::new(),
                    defaults: BatchDefaults::default(),
                    items: vec![BatchCommitItem {
                        task: None,
                        overrides: BatchItemOverride {
                            prompt: Some("verify task".into()),
                            worktree_uuid: Some("w1".into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: BatchExecutionTarget::New,
                        node_uuid: Some(node_id.into()),
                        agent_uuid: Some(agent_id.into()),
                        worktree_uuid: Some("w1".into()),
                        attempt: Some(1),
                    }],
                    source_sha256: BTreeMap::new(),
                    scope_digest: None,
                    now_ms: 1000,
                })
                .unwrap();
            st.orchestration.core.tx_batch_launch_intent(&scope, node_id, Some(agent_id), 1, &addr, 1001).unwrap();
            st.reg.finish(term_id, Some(0), None, "exited", 1010);
            let terminal = st.reg.terminals[&term_id].clone();
            let actions = observe_terminal_finish_with_secrets(&mut st, &terminal, None, 1010, &[]);
            assert!(actions.verify.is_empty(), "{req} must not enqueue automated batch verify");
            assert!(actions.promote.is_empty(), "{req} must not release queue head before verification");
            assert_eq!(st.orchestration.core.state().nodes[node_id].state, NodeState::Verifying);
        }

        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }
}
