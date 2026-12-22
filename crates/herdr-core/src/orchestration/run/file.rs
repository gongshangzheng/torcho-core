//! Execution record key and validation helpers for records persisted inside
//! `core-state.json` (`CoreStateFile.runs`). Legacy `runs.json` files are
//! rejected fail-closed by `CoreStore::load`.

use super::{Run, trim_history, trim_rounds};

pub(crate) fn normalize_record(record: &mut Run) {
    trim_history(&mut record.history);
    trim_rounds(&mut record.rounds);
}
