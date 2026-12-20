//! Ordered task-chain records: bounded step types, their persisted
//! consistency checks, and the chain round-trip tests.

use super::*;
use std::collections::BTreeSet;

/// Bounds for one ordered task chain: steps, per-step acceptance commands,
/// and each stored task prompt. They keep the run record bounded beside the
/// history and round limits.
pub const CHAIN_STEPS_MAX: usize = 16;
pub const CHAIN_ACCEPTANCE_MAX: usize = 16;
pub const CHAIN_PROMPT_MAX_BYTES: usize = 8_192;

/// One step's progress in an ordered task chain. Each step owns its task
/// identity, frozen claim snapshot, acceptance commands, prompt, and evidence
/// while the run keeps one terminal, workspace, lease, and immutable role.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    #[default]
    Pending,
    Active,
    Verifying,
    Verified,
    Failed,
}

impl StepState {
    pub fn name(&self) -> &'static str {
        match self {
            StepState::Pending => "pending",
            StepState::Active => "active",
            StepState::Verifying => "verifying",
            StepState::Verified => "verified",
            StepState::Failed => "failed",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ChainStep {
    pub task: TaskRef,
    pub claim: ClaimSnapshot,
    pub acceptance: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    pub state: StepState,
    #[serde(default)]
    pub evidence: Evidence,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<crate::orchestration::run::verdict::AcceptanceOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_sent_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub final_text: String,
}

/// One run's ordered chain. `current` is the active step index while
/// incomplete and equals `steps.len()` once every step is verified.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct TaskChain {
    pub steps: Vec<ChainStep>,
    pub current: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

pub(super) fn record_chain_inconsistency(record: &Run) -> Option<String> {
    let Some(chain) = &record.chain else { return None };
    if chain.steps.len() < 2 || chain.steps.len() > CHAIN_STEPS_MAX {
        return Some(format!("chain carries {} steps; a chain has 2 to {CHAIN_STEPS_MAX}", chain.steps.len()));
    }
    let mut keys = BTreeSet::new();
    for (index, step) in chain.steps.iter().enumerate() {
        if let Some(why) = step.claim.validate().err() {
            return Some(format!("chain step {index} carries an invalid claim: {why}"));
        }
        if step.acceptance.is_empty()
            || step.acceptance.len() > CHAIN_ACCEPTANCE_MAX
            || step.acceptance.iter().any(|command| command.trim().is_empty() || command.contains('\0'))
        {
            return Some(format!("chain step {index} carries an invalid acceptance command"));
        }
        if step.prompt.trim().is_empty() || step.prompt.len() > CHAIN_PROMPT_MAX_BYTES {
            return Some(format!("chain step {index} carries an invalid prompt"));
        }
        if !keys.insert(step.task.key()) {
            return Some(format!("chain step {index} duplicates a task identity"));
        }
    }
    if chain.current > chain.steps.len() {
        return Some(format!("chain current {} exceeds {} steps", chain.current, chain.steps.len()));
    }
    if chain.completed_ms.is_some() {
        if chain.current != chain.steps.len() || chain.steps.iter().any(|s| s.state != StepState::Verified) {
            return Some("completed chain is not at the end with every step verified".into());
        }
    } else {
        if chain.current >= chain.steps.len() {
            return Some("incomplete chain has no current step".into());
        }
        if chain.steps[..chain.current].iter().any(|s| s.state != StepState::Verified) {
            return Some("chain steps before the current step are not all verified".into());
        }
        if chain.steps[chain.current + 1..].iter().any(|s| s.state != StepState::Pending) {
            return Some("chain steps after the current step are not all pending".into());
        }
        if matches!(chain.steps[chain.current].state, StepState::Pending | StepState::Verified) {
            return Some("incomplete chain current step is not active, verifying, or failed".into());
        }
    }
    None
}

impl Run {
    pub fn is_chain(&self) -> bool {
        self.chain.is_some()
    }

    pub fn chain_complete(&self) -> bool {
        self.chain.as_ref().is_some_and(|chain| {
            chain.completed_ms.is_some()
                && chain.current == chain.steps.len()
                && chain.steps.iter().all(|step| step.state == StepState::Verified)
        })
    }

    pub fn chain_verified_count(&self) -> usize {
        self.chain
            .as_ref()
            .map_or(0, |chain| chain.steps.iter().filter(|step| step.state == StepState::Verified).count())
    }

    pub fn chain_current_step(&self) -> Option<&ChainStep> {
        let chain = self.chain.as_ref()?;
        chain.steps.get(chain.current)
    }

    pub fn holds_task(&self, key: &TaskKey) -> bool {
        match &self.chain {
            Some(chain) => chain.steps.iter().any(|step| step.task.key() == *key),
            None => self.task.key() == *key,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{
        ClaimScope, ClaimSnapshot, Evidence, FILE, Run, State, Table, TaskRef, sample_record,
    };
    use serde_json::{Value, json};

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    fn scratch_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-run-chain-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn chained_record() -> Run {
        use crate::orchestration::run::verdict::AcceptanceOutcome;
        let mut record = sample_record(State::Executing);
        record.acceptance.clear();
        record.claim = Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["a.txt".into()],
            resources: Vec::new(),
            position: None,
        });
        record.chain = Some(TaskChain {
            current: 1,
            completed_ms: None,
            workspace_path: Some("/tmp/ws".into()),
            branch: Some("torcho/chain".into()),
            steps: vec![
                ChainStep {
                    task: TaskRef::direct("one", Some("One".into())),
                    claim: ClaimSnapshot {
                        scope: ClaimScope::Proven,
                        files: vec!["a.txt".into()],
                        resources: Vec::new(),
                        position: None,
                    },
                    acceptance: vec!["test -f a.txt".into()],
                    prompt: "Do one".into(),
                    state: StepState::Verified,
                    evidence: Evidence {
                        recorded: true,
                        commit: Some("1111111111111111111111111111111111111111".into()),
                        recorded_ms: Some(1100),
                    },
                    outcomes: vec![AcceptanceOutcome { command: "test -f a.txt".into(), exit_code: 0 }],
                    prompt_sent_ms: Some(1050),
                    final_text: "done one".into(),
                },
                ChainStep {
                    task: TaskRef::direct("two", None),
                    claim: ClaimSnapshot {
                        scope: ClaimScope::Proven,
                        files: vec!["b.txt".into()],
                        resources: vec!["res-one".into()],
                        position: None,
                    },
                    acceptance: vec!["test -f b.txt".into()],
                    prompt: "Do two".into(),
                    state: StepState::Active,
                    evidence: Evidence::default(),
                    outcomes: Vec::new(),
                    prompt_sent_ms: None,
                    final_text: String::new(),
                },
            ],
        });
        record
    }

    #[test]
    fn chain_records_round_trip_and_keep_per_step_evidence() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let record = chained_record();
        let table = table_with(record.clone());
        std::fs::write(&path, encode_file(&table.snapshot().runs).expect("v2 bytes")).expect("write");
        let loaded = Table::load(&path);
        assert!(loaded.unreadable.is_none(), "{:?}", loaded.unreadable);
        let again = loaded.get(&record.run_id, 1).expect("record");
        assert_eq!(again, &record);
        assert!(!again.chain_complete());
        assert_eq!(again.chain_verified_count(), 1);
        assert_eq!(again.chain.as_ref().expect("chain").steps[0].outcomes[0].exit_code, 0);
        let view = serde_json::to_value(table.snapshot()).expect("snapshot");
        assert_eq!(view["runs"][0]["chain"]["steps"].as_array().map(Vec::len), Some(2));
        assert_eq!(view["runs"][0]["chain"]["steps"][0]["evidence"]["recorded"], true);
        assert_eq!(view["runs"][0]["chain"]["steps"][1]["claim"]["resources"], json!(["res-one"]));
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn malformed_chain_records_are_unreadable() {
        let base = || serde_json::to_value(chained_record()).expect("serializes");
        let mut duplicate = base();
        duplicate["chain"]["steps"][1]["task"] = duplicate["chain"]["steps"][0]["task"].clone();
        let mut empty_acceptance = base();
        empty_acceptance["chain"]["steps"][0]["acceptance"] = json!([]);
        let mut bad_claim = base();
        bad_claim["chain"]["steps"][0]["claim"]["files"] = json!([]);
        let mut false_complete = base();
        false_complete["chain"]["completed_ms"] = json!(1200);
        let mut false_current = base();
        false_current["chain"]["completed_ms"] = Value::Null;
        false_current["chain"]["current"] = json!(2);
        let mut backwards = base();
        backwards["chain"]["steps"][1]["state"] = json!("verified");
        backwards["chain"]["steps"][1]["evidence"]["recorded"] = json!(true);
        let cases = [duplicate, empty_acceptance, bad_claim, false_complete, false_current, backwards];
        for (index, row) in cases.into_iter().enumerate() {
            let dir = scratch_dir();
            let path = dir.join(FILE);
            std::fs::write(&path, encode_values(&[row]).expect("v2 bytes")).expect("write");
            let loaded = Table::load(&path);
            let why = loaded.unreadable.as_deref().expect("case must be unreadable");
            assert!(!why.contains("hc-runs-v2"), "case {index} failed on format instead of chain invariant: {why}");
            assert!(loaded.runs.is_empty(), "case {index} reads no record");
            std::fs::remove_dir_all(dir).expect("clean up");
        }
    }
}
