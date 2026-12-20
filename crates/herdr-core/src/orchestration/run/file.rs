//! Execution record key and validation helpers for records persisted inside
//! `core-state.json` (`CoreStateFile.executions`). Legacy `runs.json` files are
//! rejected fail-closed by `CoreStore::load`.

use super::{Run, record_wait_inconsistency, trim_history, trim_rounds};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) type Key = (String, u32);

/// Validate every loaded execution record before accepting the table.
pub(crate) fn validate_executions(runs: &BTreeMap<Key, Run>) -> Result<(), String> {
    let mut live_terminals: BTreeSet<(Option<&str>, &str)> = BTreeSet::new();
    for ((run_id, attempt), record) in runs {
        let at = format!("execution {run_id}:{attempt}");
        if record.run_id != *run_id || record.attempt != *attempt {
            return Err(format!("{at} key does not match record identity ({}:{})", record.run_id, record.attempt));
        }
        if record.work_role.is_none() {
            return Err(format!("{at} missing required work_role"));
        }
        let Some(claim) = &record.claim else {
            return Err(format!("{at} missing required claim"));
        };
        if let Err(why) = claim.validate() {
            return Err(format!("{at} invalid claim: {why}"));
        }
        if let Some(why) = super::chain::record_chain_inconsistency(record) {
            return Err(format!("{at} {why}"));
        }
        if let Some(why) = record_wait_inconsistency(record) {
            return Err(format!("{at} {why}"));
        }
        if !record.state.is_terminal()
            && let Some(terminal) = record.terminal.as_deref()
            && !live_terminals.insert((record.machine.as_deref(), terminal))
        {
            return Err(format!("{at} terminal {terminal} is already bound to another live execution"));
        }
    }
    Ok(())
}

pub(crate) fn normalize_record(record: &mut Run) {
    trim_history(&mut record.history);
    trim_rounds(&mut record.rounds);
}
